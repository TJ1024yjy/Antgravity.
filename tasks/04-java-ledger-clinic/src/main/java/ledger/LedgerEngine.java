package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Production ledger engine featuring:
 * - Canonical lock-ordered deadlock-free transfers & linearizable total-balance snapshots
 * - All-or-nothing atomic settlement batches with concurrent idempotency
 * - Per-account secondary index with keyset/cursor pagination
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

    private record ParsedCursor(long timestampMs, String txId) {}

    private static final String CURSOR_PREFIX = "v1:";

    /**
     * Descending order: timestampMs DESC, txId DESC.
     * Within any single account index, txId is strictly unique, so compare == 0 only for the same entry.
     */
    private static final Comparator<LedgerEntry> ENTRY_DESC_COMPARATOR = (a, b) -> {
        int cmp = Long.compare(b.timestampMs(), a.timestampMs());
        if (cmp != 0) {
            return cmp;
        }
        return b.txId().compareTo(a.txId());
    };

    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ConcurrentSkipListSet<LedgerEntry>> entriesByAccount = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<String>> committedBatches = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletableFuture<Boolean>> inFlightBatches = new ConcurrentHashMap<>();

    /**
     * Global lock hierarchy:
     * 1. inFlightBatches (per batchId coordination, never nested)
     * 2. globalRwLock (readLock for transfers/batches, writeLock for createAccount/getTotalSystemBalance)
     * 3. Account.lock in strictly ascending accountId lexicographical order
     */
    private final ReentrantReadWriteLock globalRwLock = new ReentrantReadWriteLock();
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
        globalRwLock.writeLock().lock();
        try {
            Account existing = accounts.get(accountId);
            if (existing == null) {
                accounts.put(accountId, new Account(accountId, initialBalanceCents));
            } else {
                existing.lock.lock();
                try {
                    existing.balanceCents = initialBalanceCents;
                } finally {
                    existing.lock.unlock();
                }
            }
        } finally {
            globalRwLock.writeLock().unlock();
        }
    }

    public long getBalance(String accountId) {
        if (accountId == null) {
            throw new LedgerException("Account not found: null");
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
        globalRwLock.writeLock().lock();
        try {
            long sum = 0L;
            for (Account acc : accounts.values()) {
                sum += acc.balanceCents;
            }
            return sum;
        } finally {
            globalRwLock.writeLock().unlock();
        }
    }

    public String transfer(String fromAccountId, String toAccountId, long amountCents, String note) {
        validateTransferArgs(fromAccountId, toAccountId, amountCents);

        String txId;
        String safeNote = note == null ? "" : note;

        globalRwLock.readLock().lock();
        try {
            Account from = accounts.get(fromAccountId);
            Account to = accounts.get(toAccountId);
            if (from == null || to == null) {
                throw new LedgerException("Account not found");
            }

            Account first = fromAccountId.compareTo(toAccountId) < 0 ? from : to;
            Account second = (first == from) ? to : from;

            first.lock.lock();
            try {
                second.lock.lock();
                try {
                    if (from.balanceCents < amountCents) {
                        throw new LedgerException("Insufficient balance");
                    }
                    if (to.balanceCents > Long.MAX_VALUE - amountCents) {
                        throw new LedgerException("Balance overflow");
                    }
                    from.balanceCents -= amountCents;
                    to.balanceCents += amountCents;

                    txId = nextTxId();
                    long now = System.currentTimeMillis();
                    indexEntry(new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, now, safeNote));
                    indexEntry(new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, now, safeNote));
                } finally {
                    second.lock.unlock();
                }
            } finally {
                first.lock.unlock();
            }
        } finally {
            globalRwLock.readLock().unlock();
        }

        recordAuditPayload(txId, fromAccountId, toAccountId, amountCents);
        return txId;
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }

        // Fast path: already committed batch returns the original txId list idempotently
        List<String> committed = committedBatches.get(batchId);
        if (committed != null) {
            return committed;
        }

        // Defensive copy and input validation before acquiring coordination state
        List<TransferInstruction> validated = new ArrayList<>(instructions.size());
        for (TransferInstruction ins : instructions) {
            if (ins == null) {
                throw new IllegalArgumentException("instruction must not be null");
            }
            validateTransferArgs(ins.fromAccountId(), ins.toAccountId(), ins.amountCents());
            validated.add(ins);
        }

        while (true) {
            committed = committedBatches.get(batchId);
            if (committed != null) {
                return committed;
            }

            CompletableFuture<Boolean> myFuture = new CompletableFuture<>();
            CompletableFuture<Boolean> existingFuture = inFlightBatches.putIfAbsent(batchId, myFuture);
            if (existingFuture != null) {
                // Another thread is currently executing this batchId; wait for its outcome
                try {
                    existingFuture.get();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new LedgerException("Interrupted while awaiting batch: " + batchId);
                } catch (ExecutionException ignored) {
                    // Leader failed; loop to re-check or retry
                }
                continue;
            }

            // Won leadership for this batchId; re-check committedBatches to close ABA window
            boolean succeeded = false;
            try {
                committed = committedBatches.get(batchId);
                if (committed != null) {
                    succeeded = true;
                    return committed;
                }

                List<String> txIds = executeAtomicBatch(validated);
                committedBatches.put(batchId, txIds);
                succeeded = true;
                return txIds;
            } finally {
                inFlightBatches.remove(batchId, myFuture);
                myFuture.complete(succeeded);
            }
        }
    }

    private List<String> executeAtomicBatch(List<TransferInstruction> instructions) {
        if (instructions.isEmpty()) {
            return List.of();
        }

        // Canonical sorted deduplicated account IDs for deadlock-free multi-account locking
        TreeSet<String> sortedAccountIds = new TreeSet<>();
        for (TransferInstruction ins : instructions) {
            sortedAccountIds.add(ins.fromAccountId());
            sortedAccountIds.add(ins.toAccountId());
        }

        List<String> txIds = new ArrayList<>(instructions.size());
        List<Account> lockedAccounts = new ArrayList<>(sortedAccountIds.size());

        globalRwLock.readLock().lock();
        try {
            // Resolve all accounts first
            List<Account> resolved = new ArrayList<>(sortedAccountIds.size());
            for (String accId : sortedAccountIds) {
                Account acc = accounts.get(accId);
                if (acc == null) {
                    throw new LedgerException("Account not found: " + accId);
                }
                resolved.add(acc);
            }

            // Lock all involved accounts in strictly ascending accountId order
            try {
                for (Account acc : resolved) {
                    acc.lock.lock();
                    lockedAccounts.add(acc);
                }

                // Dry-run simulation to verify all instructions (including chained transfers) before any mutation
                Map<String, Long> simulatedBalances = new HashMap<>(resolved.size() * 2);
                for (Account acc : resolved) {
                    simulatedBalances.put(acc.id, acc.balanceCents);
                }

                for (TransferInstruction ins : instructions) {
                    long fromBal = simulatedBalances.get(ins.fromAccountId());
                    long toBal = simulatedBalances.get(ins.toAccountId());
                    long amt = ins.amountCents();
                    if (fromBal < amt) {
                        throw new LedgerException("Insufficient balance for account: " + ins.fromAccountId());
                    }
                    if (toBal > Long.MAX_VALUE - amt) {
                        throw new LedgerException("Balance overflow for account: " + ins.toAccountId());
                    }
                    simulatedBalances.put(ins.fromAccountId(), fromBal - amt);
                    simulatedBalances.put(ins.toAccountId(), toBal + amt);
                }

                // All checks succeeded -> atomic commit (cannot fail)
                for (Account acc : resolved) {
                    acc.balanceCents = simulatedBalances.get(acc.id);
                }

                long now = System.currentTimeMillis();
                for (TransferInstruction ins : instructions) {
                    String txId = nextTxId();
                    txIds.add(txId);
                    String safeNote = ins.note() == null ? "" : ins.note();
                    indexEntry(new LedgerEntry(txId, ins.fromAccountId(), ins.toAccountId(), -ins.amountCents(), now, safeNote));
                    indexEntry(new LedgerEntry(txId, ins.toAccountId(), ins.fromAccountId(), ins.amountCents(), now, safeNote));
                }
            } finally {
                for (int i = lockedAccounts.size() - 1; i >= 0; i--) {
                    lockedAccounts.get(i).lock.unlock();
                }
            }
        } finally {
            globalRwLock.readLock().unlock();
        }

        // Populate audit cache before marking batch committed so concurrent replayers can also read payloads
        for (int i = 0; i < instructions.size(); i++) {
            TransferInstruction ins = instructions.get(i);
            recordAuditPayload(txIds.get(i), ins.fromAccountId(), ins.toAccountId(), ins.amountCents());
        }

        return List.copyOf(txIds);
    }

    public String recordEntryForTesting(
            String accountId,
            String counterpartyId,
            long deltaCents,
            long timestampMs,
            String note
    ) {
        if (accountId == null) {
            throw new IllegalArgumentException("accountId required");
        }
        String txId = nextTxId();
        String safeCounterparty = counterpartyId == null ? "" : counterpartyId;
        String safeNote = note == null ? "" : note;
        indexEntry(new LedgerEntry(txId, accountId, safeCounterparty, deltaCents, timestampMs, safeNote));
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
            throw new IllegalArgumentException("limit out of bounds: " + limit);
        }

        ParsedCursor parsedCursor = null;
        if (cursor != null && !cursor.isEmpty()) {
            parsedCursor = decodeCursor(cursor);
        }

        if (fromEpochMs > toEpochMs) {
            return new PageResult(List.of(), null);
        }

        ConcurrentSkipListSet<LedgerEntry> accountEntries = entriesByAccount.get(accountId);
        if (accountEntries == null || accountEntries.isEmpty()) {
            return new PageResult(List.of(), null);
        }

        Iterator<LedgerEntry> it = openCursorIterator(accountEntries, toEpochMs, parsedCursor);
        List<LedgerEntry> items = new ArrayList<>(Math.min(limit, 32));
        boolean hasMore = false;

        while (it.hasNext()) {
            LedgerEntry entry = it.next();
            if (entry.timestampMs() > toEpochMs) {
                continue;
            }
            if (entry.timestampMs() < fromEpochMs) {
                break;
            }
            if (items.size() == limit) {
                hasMore = true;
                break;
            }
            items.add(entry);
        }

        String nextCursor = hasMore ? encodeCursor(items.get(items.size() - 1)) : null;
        return new PageResult(Collections.unmodifiableList(items), nextCursor);
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }

    private void validateTransferArgs(String fromAccountId, String toAccountId, long amountCents) {
        if (fromAccountId == null || toAccountId == null) {
            throw new IllegalArgumentException("account ids required");
        }
        if (fromAccountId.equals(toAccountId)) {
            throw new IllegalArgumentException("self-transfer is not allowed");
        }
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
    }

    private void indexEntry(LedgerEntry entry) {
        ConcurrentSkipListSet<LedgerEntry> set = entriesByAccount.computeIfAbsent(
                entry.accountId(),
                k -> new ConcurrentSkipListSet<>(ENTRY_DESC_COMPARATOR)
        );
        set.add(entry);
    }

    private void recordAuditPayload(String txId, String fromAccountId, String toAccountId, long amountCents) {
        String payload = txId + ":" + fromAccountId + "->" + toAccountId + ":" + amountCents;
        auditCache.put(txId, payload.getBytes(StandardCharsets.UTF_8));
    }

    private String nextTxId() {
        long seq = txSeq.incrementAndGet();
        String digits = Long.toString(seq);
        if (digits.length() >= 12) {
            return "tx-" + digits;
        }
        char[] buf = new char[15];
        buf[0] = 't';
        buf[1] = 'x';
        buf[2] = '-';
        int pad = 12 - digits.length();
        for (int i = 0; i < pad; i++) {
            buf[3 + i] = '0';
        }
        digits.getChars(0, digits.length(), buf, 3 + pad);
        return new String(buf);
    }

    private Iterator<LedgerEntry> openCursorIterator(
            ConcurrentSkipListSet<LedgerEntry> accountEntries,
            long toEpochMs,
            ParsedCursor parsedCursor
    ) {
        if (parsedCursor != null && parsedCursor.timestampMs() <= toEpochMs) {
            LedgerEntry sentinel = new LedgerEntry(
                    parsedCursor.txId(), "", "", 0L, parsedCursor.timestampMs(), ""
            );
            NavigableSet<LedgerEntry> tail = accountEntries.tailSet(sentinel, false);
            return tail.iterator();
        }
        if (toEpochMs == Long.MAX_VALUE) {
            return accountEntries.iterator();
        }
        // (toEpochMs + 1, "") precedes every entry with timestampMs <= toEpochMs in DESC order
        LedgerEntry upperSentinel = new LedgerEntry("", "", "", 0L, toEpochMs + 1L, "");
        return accountEntries.tailSet(upperSentinel, false).iterator();
    }

    private static String encodeCursor(LedgerEntry entry) {
        return encodeCursor(entry.timestampMs(), entry.txId());
    }

    private static String encodeCursor(long timestampMs, String txId) {
        String raw = CURSOR_PREFIX + timestampMs + ":" + txId;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private static ParsedCursor decodeCursor(String cursor) {
        final byte[] decodedBytes;
        try {
            decodedBytes = Base64.getUrlDecoder().decode(cursor);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid cursor format", e);
        }
        String decoded = new String(decodedBytes, StandardCharsets.UTF_8);
        if (!decoded.startsWith(CURSOR_PREFIX)) {
            throw new IllegalArgumentException("Invalid cursor format");
        }
        int secondColon = decoded.indexOf(':', CURSOR_PREFIX.length());
        if (secondColon <= CURSOR_PREFIX.length() || secondColon == decoded.length() - 1) {
            throw new IllegalArgumentException("Invalid cursor format");
        }
        String tsPart = decoded.substring(CURSOR_PREFIX.length(), secondColon);
        String txIdPart = decoded.substring(secondColon + 1);
        final long ts;
        try {
            ts = Long.parseLong(tsPart);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid cursor timestamp", e);
        }
        if (txIdPart.isEmpty() || !encodeCursor(ts, txIdPart).equals(cursor)) {
            throw new IllegalArgumentException("Invalid cursor format");
        }
        return new ParsedCursor(ts, txIdPart);
    }
}
