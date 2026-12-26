package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Production-hardened concurrent ledger engine:
 * - Deadlock-free canonical account lock ordering + snapshot-consistent total balance
 * - All-or-nothing atomic and idempotent settlement batches
 * - Per-account ConcurrentSkipListSet index with O(log M + limit) keyset cursor pagination
 * - Bounded LRU audit cache
 */
public class LedgerEngine {
    static final class Account {
        final String id;
        final ReentrantLock lock = new ReentrantLock();
        long balanceCents;

        Account(String id, long balanceCents) {
            this.id = id;
            this.balanceCents = balanceCents;
        }
    }

    private static final String CURSOR_PREFIX = "v1:";
    private static final String MAX_TX_ID = "\uffff\uffff\uffff\uffff";

    private static final Comparator<LedgerEntry> LEDGER_DESC_ORDER =
            Comparator.comparingLong(LedgerEntry::timestampMs).reversed()
                    .thenComparing(LedgerEntry::txId, Comparator.reverseOrder());

    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ConcurrentSkipListSet<LedgerEntry>> accountLedgers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<String>> committedBatches = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Object> batchLocks = new ConcurrentHashMap<>();
    private final ReentrantReadWriteLock systemBarrier = new ReentrantReadWriteLock();
    private final AuditCache auditCache;
    private final AtomicLong txSeq = new AtomicLong(0);

    public LedgerEngine() {
        this(1024);
    }

    public LedgerEngine(int maxAuditEntries) {
        this.auditCache = new AuditCache(maxAuditEntries);
    }

    public void createAccount(String accountId, long initialBalanceCents) {
        if (accountId == null || accountId.isBlank()) {
            throw new IllegalArgumentException("accountId required");
        }
        if (initialBalanceCents < 0) {
            throw new IllegalArgumentException("initialBalanceCents must be >= 0");
        }
        systemBarrier.writeLock().lock();
        try {
            accounts.put(accountId, new Account(accountId, initialBalanceCents));
            accountLedgers.computeIfAbsent(accountId, k -> new ConcurrentSkipListSet<>(LEDGER_DESC_ORDER));
        } finally {
            systemBarrier.writeLock().unlock();
        }
    }

    public long getBalance(String accountId) {
        if (accountId == null) {
            throw new IllegalArgumentException("accountId required");
        }
        Account acc = accounts.get(accountId);
        if (acc == null) {
            throw new LedgerException("Account not found: " + accountId);
        }
        acc.lock.lock();
        try {
            return acc.balanceCents;
        } finally {
            acc.lock.unlock();
        }
    }

    public long getTotalSystemBalance() {
        systemBarrier.writeLock().lock();
        try {
            long sum = 0;
            for (Account acc : accounts.values()) {
                acc.lock.lock();
                try {
                    sum = Math.addExact(sum, acc.balanceCents);
                } finally {
                    acc.lock.unlock();
                }
            }
            return sum;
        } finally {
            systemBarrier.writeLock().unlock();
        }
    }

    public String transfer(String fromAccountId, String toAccountId, long amountCents, String note) {
        if (fromAccountId == null || toAccountId == null || fromAccountId.isBlank() || toAccountId.isBlank()) {
            throw new IllegalArgumentException("account ids required");
        }
        if (fromAccountId.equals(toAccountId)) {
            throw new IllegalArgumentException("self-transfer is not allowed");
        }
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }

        systemBarrier.readLock().lock();
        try {
            Account from = accounts.get(fromAccountId);
            Account to = accounts.get(toAccountId);
            if (from == null || to == null) {
                throw new LedgerException("Account not found");
            }

            Account first = fromAccountId.compareTo(toAccountId) < 0 ? from : to;
            Account second = first == from ? to : from;

            String txId;
            first.lock.lock();
            try {
                second.lock.lock();
                try {
                    if (from.balanceCents < amountCents) {
                        throw new LedgerException("Insufficient balance");
                    }
                    long updatedTo = Math.addExact(to.balanceCents, amountCents);
                    from.balanceCents -= amountCents;
                    to.balanceCents = updatedTo;

                    txId = nextTxId();
                    long now = System.currentTimeMillis();
                    String safeNote = note == null ? "" : note;
                    indexEntry(new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, now, safeNote));
                    indexEntry(new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, now, safeNote));
                } finally {
                    second.lock.unlock();
                }
            } finally {
                first.lock.unlock();
            }

            cacheAuditPayload(txId, fromAccountId, toAccountId, amountCents);
            return txId;
        } finally {
            systemBarrier.readLock().unlock();
        }
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }

        List<String> cached = committedBatches.get(batchId);
        if (cached != null) {
            return cached;
        }

        Object batchGuard = batchLocks.computeIfAbsent(batchId, k -> new Object());
        synchronized (batchGuard) {
            cached = committedBatches.get(batchId);
            if (cached != null) {
                return cached;
            }

            // Pre-validate instruction parameters and collect distinct accounts in canonical order.
            TreeSet<String> sortedAccountIds = new TreeSet<>();
            for (TransferInstruction ins : instructions) {
                if (ins == null || ins.fromAccountId() == null || ins.toAccountId() == null
                        || ins.fromAccountId().isBlank() || ins.toAccountId().isBlank()) {
                    throw new IllegalArgumentException("invalid account id in batch instruction");
                }
                if (ins.fromAccountId().equals(ins.toAccountId())) {
                    throw new IllegalArgumentException("self-transfer is not allowed in batch");
                }
                if (ins.amountCents() <= 0) {
                    throw new IllegalArgumentException("amount must be positive in batch");
                }
                sortedAccountIds.add(ins.fromAccountId());
                sortedAccountIds.add(ins.toAccountId());
            }

            if (instructions.isEmpty()) {
                List<String> empty = List.of();
                committedBatches.put(batchId, empty);
                return empty;
            }

            List<String> resultIds;
            List<TransferInstruction> auditList = instructions;

            systemBarrier.readLock().lock();
            try {
                List<Account> lockedAccounts = new ArrayList<>(sortedAccountIds.size());
                Map<String, Account> accountMap = new HashMap<>(sortedAccountIds.size() * 2);
                for (String accId : sortedAccountIds) {
                    Account acc = accounts.get(accId);
                    if (acc == null) {
                        throw new LedgerException("Account not found: " + accId);
                    }
                    accountMap.put(accId, acc);
                }

                try {
                    for (String accId : sortedAccountIds) {
                        Account acc = accountMap.get(accId);
                        acc.lock.lock();
                        lockedAccounts.add(acc);
                    }

                    // Stage balance mutations so any failure rolls back 100% cleanly.
                    Map<String, Long> stagedBalances = new HashMap<>(lockedAccounts.size() * 2);
                    for (Account acc : lockedAccounts) {
                        stagedBalances.put(acc.id, acc.balanceCents);
                    }

                    for (TransferInstruction ins : instructions) {
                        long fromBal = stagedBalances.get(ins.fromAccountId());
                        if (fromBal < ins.amountCents()) {
                            throw new LedgerException("Insufficient balance for " + ins.fromAccountId());
                        }
                        long toBal = stagedBalances.get(ins.toAccountId());
                        stagedBalances.put(ins.fromAccountId(), fromBal - ins.amountCents());
                        stagedBalances.put(ins.toAccountId(), Math.addExact(toBal, ins.amountCents()));
                    }

                    // Commit staged balances and emit ledger entries atomically.
                    for (Account acc : lockedAccounts) {
                        acc.balanceCents = stagedBalances.get(acc.id);
                    }

                    long now = System.currentTimeMillis();
                    List<String> txIds = new ArrayList<>(instructions.size());
                    for (TransferInstruction ins : instructions) {
                        String txId = nextTxId();
                        txIds.add(txId);
                        String safeNote = ins.note() == null ? "" : ins.note();
                        indexEntry(new LedgerEntry(txId, ins.fromAccountId(), ins.toAccountId(), -ins.amountCents(), now, safeNote));
                        indexEntry(new LedgerEntry(txId, ins.toAccountId(), ins.fromAccountId(), ins.amountCents(), now, safeNote));
                    }
                    resultIds = List.copyOf(txIds);
                    committedBatches.put(batchId, resultIds);
                } finally {
                    for (int i = lockedAccounts.size() - 1; i >= 0; i--) {
                        lockedAccounts.get(i).lock.unlock();
                    }
                }
            } finally {
                systemBarrier.readLock().unlock();
            }

            for (int i = 0; i < resultIds.size(); i++) {
                TransferInstruction ins = auditList.get(i);
                cacheAuditPayload(resultIds.get(i), ins.fromAccountId(), ins.toAccountId(), ins.amountCents());
            }
            return resultIds;
        }
    }

    public String recordEntryForTesting(
            String accountId,
            String counterpartyId,
            long deltaCents,
            long timestampMs,
            String note
    ) {
        if (accountId == null || accountId.isBlank()) {
            throw new IllegalArgumentException("accountId required");
        }
        String txId = nextTxId();
        indexEntry(new LedgerEntry(
                txId,
                accountId,
                counterpartyId == null ? "" : counterpartyId,
                deltaCents,
                timestampMs,
                note == null ? "" : note
        ));
        return txId;
    }

    public PageResult queryLedger(
            String accountId,
            long fromEpochMs,
            long toEpochMs,
            String cursor,
            int limit
    ) {
        if (accountId == null) {
            throw new IllegalArgumentException("accountId required");
        }
        if (limit < 1 || limit > 200) {
            throw new IllegalArgumentException("limit out of bounds");
        }

        ParsedCursor parsedCursor = parseCursor(cursor);
        if (fromEpochMs > toEpochMs) {
            return new PageResult(List.of(), null);
        }

        ConcurrentSkipListSet<LedgerEntry> ledger = accountLedgers.get(accountId);
        if (ledger == null || ledger.isEmpty()) {
            return new PageResult(List.of(), null);
        }

        LedgerEntry startBound;
        boolean startInclusive;
        if (parsedCursor == null || parsedCursor.timestampMs > toEpochMs) {
            startBound = new LedgerEntry(MAX_TX_ID, "", "", 0L, toEpochMs, "");
            startInclusive = true;
        } else {
            startBound = new LedgerEntry(parsedCursor.txId, "", "", 0L, parsedCursor.timestampMs, "");
            startInclusive = false;
        }

        NavigableSet<LedgerEntry> view = ledger.tailSet(startBound, startInclusive);
        List<LedgerEntry> page = new ArrayList<>(Math.min(limit, 32));
        boolean hasMore = false;

        Iterator<LedgerEntry> it = view.iterator();
        while (it.hasNext()) {
            LedgerEntry entry = it.next();
            if (entry.timestampMs() < fromEpochMs) {
                break;
            }
            if (page.size() < limit) {
                page.add(entry);
            } else {
                hasMore = true;
                break;
            }
        }

        String nextCursor = null;
        if (hasMore && !page.isEmpty()) {
            LedgerEntry last = page.get(page.size() - 1);
            nextCursor = encodeCursor(last.timestampMs(), last.txId());
        }
        return new PageResult(List.copyOf(page), nextCursor);
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }

    private String nextTxId() {
        return String.format("tx-%012d", txSeq.incrementAndGet());
    }

    private void indexEntry(LedgerEntry entry) {
        accountLedgers
                .computeIfAbsent(entry.accountId(), k -> new ConcurrentSkipListSet<>(LEDGER_DESC_ORDER))
                .add(entry);
    }

    private void cacheAuditPayload(String txId, String fromAccountId, String toAccountId, long amountCents) {
        byte[] payload = (txId + ":" + fromAccountId + "->" + toAccountId + ":" + amountCents)
                .getBytes(StandardCharsets.UTF_8);
        auditCache.put(txId, payload);
    }

    private static String encodeCursor(long timestampMs, String txId) {
        return CURSOR_PREFIX + timestampMs + ":" + txId;
    }

    private record ParsedCursor(long timestampMs, String txId) {}

    private static ParsedCursor parseCursor(String cursor) {
        if (cursor == null || cursor.isEmpty()) {
            return null;
        }
        if (!cursor.startsWith(CURSOR_PREFIX)) {
            throw new IllegalArgumentException("Invalid cursor format");
        }
        String rest = cursor.substring(CURSOR_PREFIX.length());
        int colonIdx = rest.indexOf(':');
        if (colonIdx <= 0 || colonIdx == rest.length() - 1) {
            throw new IllegalArgumentException("Invalid cursor format");
        }
        String tsPart = rest.substring(0, colonIdx);
        String txIdPart = rest.substring(colonIdx + 1);
        if (txIdPart.isBlank()) {
            throw new IllegalArgumentException("Invalid cursor txId");
        }
        final long ts;
        try {
            ts = Long.parseLong(tsPart);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid cursor timestamp", e);
        }
        return new ParsedCursor(ts, txIdPart);
    }
}
