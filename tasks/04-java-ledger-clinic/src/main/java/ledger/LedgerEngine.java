package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Production-grade ledger engine.
 *
 * Concurrency design:
 * - Every account owns a ReentrantLock; multi-account operations always
 *   acquire locks in ascending accountId order (canonical ordering), which
 *   makes AB-BA deadlocks impossible for transfers, batches and snapshots.
 * - Settlement batches validate + simulate on balance copies while holding
 *   all involved locks, then commit atomically (all-or-nothing). Committed
 *   batch results are memoized for idempotent replay; failed batches leave
 *   no trace.
 * - Ledger entries are indexed per account in a ConcurrentSkipListSet ordered
 *   by (timestampMs DESC, txId DESC), enabling O(log n + page) keyset cursor
 *   pagination that is stable under concurrent inserts.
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

    private static final Comparator<LedgerEntry> ENTRY_ORDER =
            Comparator.comparingLong(LedgerEntry::timestampMs).reversed()
                    .thenComparing(LedgerEntry::txId, Comparator.reverseOrder());

    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ConcurrentSkipListSet<LedgerEntry>> entriesByAccount =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<String>> committedBatches = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Object> batchLocks = new ConcurrentHashMap<>();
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
        accounts.put(accountId, new Account(accountId, initialBalanceCents));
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
        // Consistent snapshot: lock every account in canonical (id) order,
        // the same order used by transfers and batches, so no torn totals.
        List<Account> ordered = new ArrayList<>(accounts.values());
        ordered.sort(Comparator.comparing(a -> a.id));
        int locked = 0;
        try {
            long sum = 0;
            for (Account acc : ordered) {
                acc.lock.lock();
                locked++;
                sum += acc.balanceCents;
            }
            return sum;
        } finally {
            for (int i = locked - 1; i >= 0; i--) {
                ordered.get(i).lock.unlock();
            }
        }
    }

    private static void lockInOrder(List<Account> ordered) {
        for (Account acc : ordered) {
            acc.lock.lock();
        }
    }

    private static void unlockInOrder(List<Account> ordered, int locked) {
        for (int i = locked - 1; i >= 0; i--) {
            ordered.get(i).lock.unlock();
        }
    }

    private void appendEntry(LedgerEntry entry) {
        entriesByAccount
                .computeIfAbsent(entry.accountId(), k -> new ConcurrentSkipListSet<>(ENTRY_ORDER))
                .add(entry);
    }

    private String nextTxId() {
        return String.format("tx-%012d", txSeq.incrementAndGet());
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
        Account from = accounts.get(fromAccountId);
        Account to = accounts.get(toAccountId);
        if (from == null || to == null) {
            throw new LedgerException("Account not found");
        }

        Account first = fromAccountId.compareTo(toAccountId) < 0 ? from : to;
        Account second = first == from ? to : from;
        String txId;
        long now;
        first.lock.lock();
        try {
            second.lock.lock();
            try {
                if (from.balanceCents < amountCents) {
                    throw new LedgerException("Insufficient balance");
                }
                from.balanceCents -= amountCents;
                to.balanceCents += amountCents;
                txId = nextTxId();
                now = System.currentTimeMillis();
            } finally {
                second.lock.unlock();
            }
        } finally {
            first.lock.unlock();
        }

        String safeNote = note == null ? "" : note;
        appendEntry(new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, now, safeNote));
        appendEntry(new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, now, safeNote));
        auditCache.put(txId, (txId + ":" + fromAccountId + "->" + toAccountId + ":" + amountCents)
                .getBytes(StandardCharsets.UTF_8));
        return txId;
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }
        List<String> done = committedBatches.get(batchId);
        if (done != null) {
            return done;
        }
        Object gate = batchLocks.computeIfAbsent(batchId, k -> new Object());
        synchronized (gate) {
            done = committedBatches.get(batchId);
            if (done != null) {
                return done;
            }
            List<String> txIds = executeBatch(instructions);
            List<String> immutable = List.copyOf(txIds);
            committedBatches.put(batchId, immutable);
            return immutable;
        }
    }

    private List<String> executeBatch(List<TransferInstruction> instructions) {
        // Phase 0: structural validation before touching any state.
        Set<String> involved = new HashSet<>();
        for (TransferInstruction ins : instructions) {
            if (ins == null || ins.fromAccountId() == null || ins.toAccountId() == null) {
                throw new IllegalArgumentException("account ids required");
            }
            if (ins.amountCents() <= 0) {
                throw new IllegalArgumentException("amount must be positive");
            }
            if (ins.fromAccountId().equals(ins.toAccountId())) {
                throw new IllegalArgumentException("self transfer forbidden");
            }
            involved.add(ins.fromAccountId());
            involved.add(ins.toAccountId());
        }
        List<Account> ordered = new ArrayList<>();
        for (String id : new TreeSet<>(involved)) {
            Account acc = accounts.get(id);
            if (acc == null) {
                throw new LedgerException("Account not found: " + id);
            }
            ordered.add(acc);
        }

        int locked = 0;
        List<String> txIds = new ArrayList<>();
        List<LedgerEntry> pendingEntries = new ArrayList<>();
        long now = System.currentTimeMillis();
        try {
            lockInOrder(ordered);
            locked = ordered.size();

            // Phase 1: simulate the whole batch on copies (supports chained
            // in-batch transfers); any failure aborts before real mutation.
            Map<String, Long> simulated = new HashMap<>();
            for (Account acc : ordered) {
                simulated.put(acc.id, acc.balanceCents);
            }
            for (TransferInstruction ins : instructions) {
                long fromBal = simulated.get(ins.fromAccountId());
                if (fromBal < ins.amountCents()) {
                    throw new LedgerException("Insufficient balance in batch for " + ins.fromAccountId());
                }
                simulated.put(ins.fromAccountId(), fromBal - ins.amountCents());
                simulated.put(ins.toAccountId(), simulated.get(ins.toAccountId()) + ins.amountCents());
                String txId = nextTxId();
                String safeNote = ins.note() == null ? "" : ins.note();
                txIds.add(txId);
                pendingEntries.add(new LedgerEntry(txId, ins.fromAccountId(), ins.toAccountId(),
                        -ins.amountCents(), now, safeNote));
                pendingEntries.add(new LedgerEntry(txId, ins.toAccountId(), ins.fromAccountId(),
                        ins.amountCents(), now, safeNote));
            }

            // Phase 2: commit balances atomically under the held locks.
            for (Account acc : ordered) {
                acc.balanceCents = simulated.get(acc.id);
            }
        } finally {
            unlockInOrder(ordered, locked);
        }

        // Phase 3: publish entries and audit payloads (thread-safe structures).
        for (LedgerEntry e : pendingEntries) {
            appendEntry(e);
        }
        for (int i = 0; i < txIds.size(); i++) {
            TransferInstruction ins = instructions.get(i);
            String txId = txIds.get(i);
            auditCache.put(txId, (txId + ":" + ins.fromAccountId() + "->" + ins.toAccountId()
                    + ":" + ins.amountCents()).getBytes(StandardCharsets.UTF_8));
        }
        return txIds;
    }

    public String recordEntryForTesting(
            String accountId,
            String counterpartyId,
            long deltaCents,
            long timestampMs,
            String note
    ) {
        String txId = nextTxId();
        appendEntry(new LedgerEntry(txId, accountId, counterpartyId, deltaCents, timestampMs,
                note == null ? "" : note));
        return txId;
    }

    private static String encodeCursor(LedgerEntry e) {
        return e.timestampMs() + ":" + e.txId();
    }

    private static LedgerEntry decodeCursor(String cursor, String accountId) {
        int sep = cursor.indexOf(':');
        if (sep <= 0 || sep == cursor.length() - 1) {
            throw new IllegalArgumentException("invalid cursor");
        }
        String tsPart = cursor.substring(0, sep);
        String txPart = cursor.substring(sep + 1);
        long ts;
        try {
            ts = Long.parseLong(tsPart);
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("invalid cursor timestamp");
        }
        if (txPart.isEmpty() || txPart.indexOf(':') >= 0) {
            throw new IllegalArgumentException("invalid cursor txId");
        }
        return new LedgerEntry(txPart, accountId, "", 0, ts, "");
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
        if (accountId == null) {
            throw new IllegalArgumentException("accountId required");
        }
        NavigableSet<LedgerEntry> index = entriesByAccount.get(accountId);
        if (index == null) {
            return new PageResult(List.of(), null);
        }
        Iterable<LedgerEntry> stream;
        if (cursor == null || cursor.isEmpty()) {
            stream = index;
        } else {
            LedgerEntry marker = decodeCursor(cursor, accountId);
            stream = index.tailSet(marker, false);
        }
        List<LedgerEntry> page = new ArrayList<>(Math.min(limit, 64));
        boolean more = false;
        for (LedgerEntry e : stream) {
            if (e.timestampMs() > toEpochMs) {
                continue;
            }
            if (e.timestampMs() < fromEpochMs) {
                break;
            }
            if (page.size() == limit) {
                more = true;
                break;
            }
            page.add(e);
        }
        String nextCursor = more && !page.isEmpty() ? encodeCursor(page.get(page.size() - 1)) : null;
        return new PageResult(page, nextCursor);
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }
}