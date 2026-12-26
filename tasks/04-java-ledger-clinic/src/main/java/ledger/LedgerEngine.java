package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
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
 * Deadlock-free, atomic, idempotent, indexed LedgerEngine.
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

    private static final Comparator<LedgerEntry> ENTRY_DESC_ORDER = (a, b) -> {
        int cmp = Long.compare(b.timestampMs(), a.timestampMs());
        if (cmp != 0) {
            return cmp;
        }
        return b.txId().compareTo(a.txId());
    };

    private static final String MAX_TX_SENTINEL = "\uffff\uffff\uffff";

    private final ReentrantReadWriteLock systemLock = new ReentrantReadWriteLock();
    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ConcurrentSkipListSet<LedgerEntry>> entriesByAccount = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Object> batchLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<String>> completedBatches = new ConcurrentHashMap<>();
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
        systemLock.writeLock().lock();
        try {
            accounts.put(accountId, new Account(accountId, initialBalanceCents));
            entriesByAccount.computeIfAbsent(accountId, k -> new ConcurrentSkipListSet<>(ENTRY_DESC_ORDER));
        } finally {
            systemLock.writeLock().unlock();
        }
    }

    public long getBalance(String accountId) {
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
        systemLock.writeLock().lock();
        try {
            long sum = 0;
            for (Account acc : accounts.values()) {
                sum += acc.balanceCents;
            }
            return sum;
        } finally {
            systemLock.writeLock().unlock();
        }
    }

    private void addEntry(LedgerEntry entry) {
        entriesByAccount
                .computeIfAbsent(entry.accountId(), k -> new ConcurrentSkipListSet<>(ENTRY_DESC_ORDER))
                .add(entry);
    }

    public String transfer(String fromAccountId, String toAccountId, long amountCents, String note) {
        if (fromAccountId == null || toAccountId == null) {
            throw new IllegalArgumentException("account ids required");
        }
        if (fromAccountId.equals(toAccountId)) {
            throw new IllegalArgumentException("self-transfer is not allowed");
        }
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }

        systemLock.readLock().lock();
        try {
            Account from = accounts.get(fromAccountId);
            Account to = accounts.get(toAccountId);
            if (from == null || to == null) {
                throw new LedgerException("Account not found");
            }

            Account first = fromAccountId.compareTo(toAccountId) < 0 ? from : to;
            Account second = first == from ? to : from;

            first.lock.lock();
            try {
                second.lock.lock();
                try {
                    if (from.balanceCents < amountCents) {
                        throw new LedgerException("Insufficient balance");
                    }
                    from.balanceCents -= amountCents;
                    to.balanceCents += amountCents;
                } finally {
                    second.lock.unlock();
                }
            } finally {
                first.lock.unlock();
            }

            String txId = String.format("tx-%012d", txSeq.incrementAndGet());
            long now = System.currentTimeMillis();
            String safeNote = note == null ? "" : note;
            addEntry(new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, now, safeNote));
            addEntry(new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, now, safeNote));
            auditCache.put(
                    txId,
                    (txId + ":" + fromAccountId + "->" + toAccountId + ":" + amountCents)
                            .getBytes(StandardCharsets.UTF_8)
            );
            return txId;
        } finally {
            systemLock.readLock().unlock();
        }
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }

        Object batchLock = batchLocks.computeIfAbsent(batchId, k -> new Object());
        synchronized (batchLock) {
            List<String> existing = completedBatches.get(batchId);
            if (existing != null) {
                return existing;
            }
            if (instructions.isEmpty()) {
                List<String> empty = List.of();
                completedBatches.put(batchId, empty);
                return empty;
            }

            TreeSet<String> accountIds = new TreeSet<>();
            for (TransferInstruction ins : instructions) {
                if (ins == null || ins.fromAccountId() == null || ins.toAccountId() == null) {
                    throw new IllegalArgumentException("invalid transfer instruction");
                }
                if (ins.fromAccountId().equals(ins.toAccountId())) {
                    throw new IllegalArgumentException("self-transfer is not allowed");
                }
                if (ins.amountCents() <= 0) {
                    throw new IllegalArgumentException("amount must be positive");
                }
                accountIds.add(ins.fromAccountId());
                accountIds.add(ins.toAccountId());
            }

            systemLock.readLock().lock();
            try {
                List<Account> lockedAccounts = new ArrayList<>(accountIds.size());
                for (String id : accountIds) {
                    Account acc = accounts.get(id);
                    if (acc == null) {
                        throw new LedgerException("Account not found: " + id);
                    }
                    lockedAccounts.add(acc);
                }

                int acquired = 0;
                try {
                    for (Account acc : lockedAccounts) {
                        acc.lock.lock();
                        acquired++;
                    }

                    // Dry-run sequentially to guarantee all-or-nothing atomicity and support chained transfers.
                    Map<String, Long> simBalances = new HashMap<>(lockedAccounts.size() * 2);
                    for (Account acc : lockedAccounts) {
                        simBalances.put(acc.id, acc.balanceCents);
                    }
                    for (TransferInstruction ins : instructions) {
                        long fromBal = simBalances.get(ins.fromAccountId());
                        if (fromBal < ins.amountCents()) {
                            throw new LedgerException("Insufficient balance in account: " + ins.fromAccountId());
                        }
                        simBalances.put(ins.fromAccountId(), fromBal - ins.amountCents());
                        simBalances.put(ins.toAccountId(), simBalances.get(ins.toAccountId()) + ins.amountCents());
                    }

                    // Commit balances atomically under all held account locks.
                    for (Account acc : lockedAccounts) {
                        acc.balanceCents = simBalances.get(acc.id);
                    }
                } finally {
                    for (int i = acquired - 1; i >= 0; i--) {
                        lockedAccounts.get(i).lock.unlock();
                    }
                }

                long now = System.currentTimeMillis();
                List<String> txIds = new ArrayList<>(instructions.size());
                for (TransferInstruction ins : instructions) {
                    String txId = String.format("tx-%012d", txSeq.incrementAndGet());
                    String safeNote = ins.note() == null ? "" : ins.note();
                    addEntry(new LedgerEntry(txId, ins.fromAccountId(), ins.toAccountId(), -ins.amountCents(), now, safeNote));
                    addEntry(new LedgerEntry(txId, ins.toAccountId(), ins.fromAccountId(), ins.amountCents(), now, safeNote));
                    auditCache.put(
                            txId,
                            (txId + ":" + ins.fromAccountId() + "->" + ins.toAccountId() + ":" + ins.amountCents())
                                    .getBytes(StandardCharsets.UTF_8)
                    );
                    txIds.add(txId);
                }

                List<String> immutable = List.copyOf(txIds);
                completedBatches.put(batchId, immutable);
                return immutable;
            } finally {
                systemLock.readLock().unlock();
            }
        }
    }

    public String recordEntryForTesting(
            String accountId,
            String counterpartyId,
            long deltaCents,
            long timestampMs,
            String note
    ) {
        String txId = String.format("tx-%012d", txSeq.incrementAndGet());
        addEntry(new LedgerEntry(txId, accountId, counterpartyId, deltaCents, timestampMs, note == null ? "" : note));
        return txId;
    }

    public PageResult queryLedger(
            String accountId,
            long fromEpochMs,
            long toEpochMs,
            String cursor,
            int limit
    ) {
        if (limit < 1 || limit > 200) {
            throw new IllegalArgumentException("limit out of bounds");
        }

        boolean hasCursor = cursor != null && !cursor.isEmpty();
        long startTs = toEpochMs;
        String startTxId = MAX_TX_SENTINEL;
        if (hasCursor) {
            int sep = cursor.indexOf('|');
            if (sep <= 0 || sep == cursor.length() - 1 || cursor.indexOf('|', sep + 1) >= 0) {
                throw new IllegalArgumentException("invalid cursor format");
            }
            try {
                startTs = Long.parseLong(cursor.substring(0, sep));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("invalid cursor timestamp", e);
            }
            startTxId = cursor.substring(sep + 1);
            if (startTxId.isEmpty()) {
                throw new IllegalArgumentException("invalid cursor txId");
            }
        }

        ConcurrentSkipListSet<LedgerEntry> set = entriesByAccount.get(accountId);
        if (set == null || set.isEmpty() || fromEpochMs > toEpochMs) {
            return new PageResult(List.of(), null);
        }

        LedgerEntry startSentinel = new LedgerEntry(startTxId, accountId, "", 0, startTs, "");
        NavigableSet<LedgerEntry> tail = set.tailSet(startSentinel, !hasCursor);

        List<LedgerEntry> page = new ArrayList<>(limit + 1);
        for (LedgerEntry e : tail) {
            if (e.timestampMs() > toEpochMs) {
                continue;
            }
            if (e.timestampMs() < fromEpochMs) {
                break;
            }
            page.add(e);
            if (page.size() > limit) {
                break;
            }
        }

        String nextCursor = null;
        if (page.size() > limit) {
            page.remove(limit);
            LedgerEntry last = page.get(limit - 1);
            nextCursor = last.timestampMs() + "|" + last.txId();
        }
        return new PageResult(page, nextCursor);
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }
}
