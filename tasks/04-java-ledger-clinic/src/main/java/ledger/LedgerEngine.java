package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Production ledger engine.
 *
 * Concurrency model: a single engine-level lock serializes all balance
 * mutations (transfer / settlement batch / entry injection). This makes
 * AB-BA deadlocks structurally impossible, keeps the system total
 * conserved at every observable point, and gives settlement batches
 * trivial all-or-nothing semantics. Per-account entries live in TreeMaps
 * keyed by (timestampMs, txId) so keyset pagination queries are
 * O(log n + limit) instead of full scans.
 */
public class LedgerEngine {
    static final class Account {
        final String id;
        long balanceCents;

        Account(String id, long balanceCents) {
            this.id = id;
            this.balanceCents = balanceCents;
        }
    }

    /** Composite sort key: (timestampMs ASC, txId ASC) total order. */
    private record EntryKey(long timestampMs, String txId)
            implements Comparable<EntryKey> {
        @Override
        public int compareTo(EntryKey o) {
            int c = Long.compare(timestampMs, o.timestampMs);
            return c != 0 ? c : txId.compareTo(o.txId);
        }
    }

    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, TreeMap<EntryKey, LedgerEntry>> entriesByAccount =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<String>> committedBatches =
            new ConcurrentHashMap<>();
    private final AuditCache auditCache;
    private final AtomicLong txSeq = new AtomicLong(0);
    private final ReentrantLock engineLock = new ReentrantLock();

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
        engineLock.lock();
        try {
            accounts.put(accountId, new Account(accountId, initialBalanceCents));
        } finally {
            engineLock.unlock();
        }
    }

    public long getBalance(String accountId) {
        engineLock.lock();
        try {
            Account acc = accounts.get(accountId);
            if (acc == null) {
                throw new LedgerException("Account not found: " + accountId);
            }
            return acc.balanceCents;
        } finally {
            engineLock.unlock();
        }
    }

    public long getTotalSystemBalance() {
        engineLock.lock();
        try {
            long sum = 0;
            for (Account acc : accounts.values()) {
                sum += acc.balanceCents;
            }
            return sum;
        } finally {
            engineLock.unlock();
        }
    }

    public String transfer(String fromAccountId, String toAccountId, long amountCents, String note) {
        if (fromAccountId == null || toAccountId == null) {
            throw new IllegalArgumentException("account ids required");
        }
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
        if (fromAccountId.equals(toAccountId)) {
            throw new IllegalArgumentException("self transfer forbidden");
        }

        engineLock.lock();
        try {
            Account from = accounts.get(fromAccountId);
            Account to = accounts.get(toAccountId);
            if (from == null || to == null) {
                throw new LedgerException("Account not found");
            }
            if (from.balanceCents < amountCents) {
                throw new LedgerException("Insufficient balance");
            }
            from.balanceCents -= amountCents;
            to.balanceCents += amountCents;

            String txId = newTxId();
            long now = System.currentTimeMillis();
            String safeNote = note == null ? "" : note;
            insertEntryLocked(fromAccountId,
                    new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, now, safeNote));
            insertEntryLocked(toAccountId,
                    new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, now, safeNote));
            auditCache.put(txId, auditPayload(txId, fromAccountId, toAccountId, amountCents));
            return txId;
        } finally {
            engineLock.unlock();
        }
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }
        List<String> committed = committedBatches.get(batchId);
        if (committed != null) {
            return committed;
        }

        // Structural validation before touching any state.
        for (TransferInstruction ins : instructions) {
            if (ins == null) {
                throw new IllegalArgumentException("null instruction in batch");
            }
            if (ins.fromAccountId() == null || ins.toAccountId() == null) {
                throw new IllegalArgumentException("account ids required");
            }
            if (ins.amountCents() <= 0) {
                throw new IllegalArgumentException("amount must be positive");
            }
            if (ins.fromAccountId().equals(ins.toAccountId())) {
                throw new IllegalArgumentException("self transfer forbidden");
            }
        }

        engineLock.lock();
        try {
            committed = committedBatches.get(batchId);
            if (committed != null) {
                return committed;
            }

            // Simulate sequentially (supports in-batch chained transfers:
            // B receives 100 in step 1 and can spend it in step 2), while
            // mutating nothing until the whole batch is proven valid.
            Map<String, Long> simulated = new HashMap<>();
            for (TransferInstruction ins : instructions) {
                long fromCurrent = simulatedBalance(simulated, ins.fromAccountId());
                long toCurrent = simulatedBalance(simulated, ins.toAccountId());
                if (fromCurrent < ins.amountCents()) {
                    throw new LedgerException("Insufficient balance in batch: "
                            + ins.fromAccountId());
                }
                simulated.put(ins.fromAccountId(), fromCurrent - ins.amountCents());
                simulated.put(ins.toAccountId(), toCurrent + ins.amountCents());
            }

            // Commit atomically; failure paths above never mutated state,
            // and failed batchIds stay unpolluted for later retry.
            List<String> txIds = new ArrayList<>(instructions.size());
            long now = System.currentTimeMillis();
            for (TransferInstruction ins : instructions) {
                Account from = accounts.get(ins.fromAccountId());
                Account to = accounts.get(ins.toAccountId());
                if (from == null || to == null) {
                    throw new LedgerException("Account not found");
                }
                from.balanceCents -= ins.amountCents();
                to.balanceCents += ins.amountCents();
                String txId = newTxId();
                String safeNote = ins.note() == null ? "" : ins.note();
                insertEntryLocked(ins.fromAccountId(), new LedgerEntry(
                        txId, ins.fromAccountId(), ins.toAccountId(), -ins.amountCents(), now, safeNote));
                insertEntryLocked(ins.toAccountId(), new LedgerEntry(
                        txId, ins.toAccountId(), ins.fromAccountId(), ins.amountCents(), now, safeNote));
                auditCache.put(txId, auditPayload(txId, ins.fromAccountId(), ins.toAccountId(),
                        ins.amountCents()));
                txIds.add(txId);
            }
            List<String> immutable = List.copyOf(txIds);
            committedBatches.put(batchId, immutable);
            return immutable;
        } finally {
            engineLock.unlock();
        }
    }

    private long simulatedBalance(Map<String, Long> simulated, String accountId) {
        Account acc = accounts.get(accountId);
        if (acc == null) {
            throw new LedgerException("Account not found");
        }
        Long delta = simulated.get(accountId);
        return delta != null ? acc.balanceCents + delta : acc.balanceCents;
    }

    private static byte[] auditPayload(String txId, String from, String to, long amount) {
        return (txId + ":" + from + "->" + to + ":" + amount).getBytes(StandardCharsets.UTF_8);
    }

    private String newTxId() {
        return String.format("tx-%012d", txSeq.incrementAndGet());
    }

    private void insertEntryLocked(String accountId, LedgerEntry e) {
        TreeMap<EntryKey, LedgerEntry> map =
                entriesByAccount.computeIfAbsent(accountId, k -> new TreeMap<>());
        map.put(new EntryKey(e.timestampMs(), e.txId()), e);
    }

    public String recordEntryForTesting(
            String accountId,
            String counterpartyId,
            long deltaCents,
            long timestampMs,
            String note
    ) {
        engineLock.lock();
        try {
            String txId = newTxId();
            insertEntryLocked(accountId, new LedgerEntry(
                    txId, accountId, counterpartyId, deltaCents, timestampMs,
                    note == null ? "" : note));
            return txId;
        } finally {
            engineLock.unlock();
        }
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
        Cursor c = parseCursor(cursor);

        engineLock.lock();
        try {
            TreeMap<EntryKey, LedgerEntry> map = entriesByAccount.get(accountId);
            if (map == null || map.isEmpty()) {
                return new PageResult(List.of(), null);
            }

            // Ascending range [from, to]; keyset pagination narrows the
            // upper bound to the cursor position (exclusive), so pages
            // stay stable even while new entries are inserted.
            EntryKey lower = new EntryKey(fromEpochMs, "");
            NavigableMap<EntryKey, LedgerEntry> range =
                    (toEpochMs == Long.MAX_VALUE)
                            ? map.tailMap(lower, true)
                            : map.subMap(lower, true, new EntryKey(toEpochMs + 1, ""), false);
            if (c != null) {
                range = range.headMap(c.toKey(), false);
            }

            List<LedgerEntry> items = new ArrayList<>(Math.min(limit, 64));
            EntryKey lastKey = null;
            var it = range.descendingMap().entrySet().iterator();
            for (int count = 0; count < limit && it.hasNext(); count++) {
                var e = it.next();
                items.add(e.getValue());
                lastKey = e.getKey();
            }
            if (items.isEmpty()) {
                return new PageResult(List.of(), null);
            }
            String nextCursor = it.hasNext() ? encodeCursor(lastKey) : null;
            return new PageResult(items, nextCursor);
        } finally {
            engineLock.unlock();
        }
    }

    private record Cursor(long timestampMs, String txId) {
        EntryKey toKey() {
            return new EntryKey(timestampMs, txId);
        }
    }

    private static Cursor parseCursor(String cursor) {
        if (cursor == null || cursor.isEmpty()) {
            return null;
        }
        int idx = cursor.indexOf(':');
        if (idx <= 0 || idx == cursor.length() - 1) {
            throw new IllegalArgumentException("invalid cursor format");
        }
        long ts;
        try {
            ts = Long.parseLong(cursor.substring(0, idx));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid cursor format");
        }
        String txPart = cursor.substring(idx + 1);
        if (txPart.isBlank()) {
            throw new IllegalArgumentException("invalid cursor format");
        }
        return new Cursor(ts, txPart);
    }

    private static String encodeCursor(EntryKey key) {
        return key.timestampMs() + ":" + key.txId();
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }
}
