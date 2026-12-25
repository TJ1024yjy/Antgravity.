package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/**
 * Thread-safe ledger engine. A single global lock eliminates AB-BA deadlocks and
 * makes transfers and settlement batches atomic; per-account ordered maps provide
 * O(log N) keyset-paginated range queries.
 */
public class LedgerEngine {
    private static final Pattern CURSOR_PATTERN = Pattern.compile("^-?\\d+:.+$");
    private static final String MAX_TX_ID = "\uffff".repeat(16);

    /** Composite sort key in ascending (timestampMs, txId) order. */
    private record EntryKey(long timestampMs, String txId) implements Comparable<EntryKey> {
        @Override
        public int compareTo(EntryKey other) {
            int cmp = Long.compare(this.timestampMs, other.timestampMs);
            return cmp != 0 ? cmp : this.txId.compareTo(other.txId);
        }
    }

    static final class Account {
        final String id;
        long balanceCents;

        Account(String id, long balanceCents) {
            this.id = id;
            this.balanceCents = balanceCents;
        }
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Account> accounts = new HashMap<>();
    private final Map<String, NavigableMap<EntryKey, LedgerEntry>> entriesByAccount = new HashMap<>();
    private final Map<String, List<String>> committedBatches = new HashMap<>();
    private final AuditCache auditCache;
    private long txSeq = 0;
    private long totalBalance = 0;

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
        lock.lock();
        try {
            Account previous = accounts.put(accountId, new Account(accountId, initialBalanceCents));
            if (previous != null) {
                totalBalance -= previous.balanceCents;
            }
            totalBalance += initialBalanceCents;
            entriesByAccount.computeIfAbsent(accountId, k -> new TreeMap<>());
        } finally {
            lock.unlock();
        }
    }

    public long getBalance(String accountId) {
        lock.lock();
        try {
            Account acc = accounts.get(accountId);
            if (acc == null) {
                throw new LedgerException("Account not found: " + accountId);
            }
            return acc.balanceCents;
        } finally {
            lock.unlock();
        }
    }

    public long getTotalSystemBalance() {
        lock.lock();
        try {
            return totalBalance;
        } finally {
            lock.unlock();
        }
    }

    public String transfer(String fromAccountId, String toAccountId, long amountCents, String note) {
        lock.lock();
        try {
            return transferLocked(fromAccountId, toAccountId, amountCents, note);
        } finally {
            lock.unlock();
        }
    }

    private String transferLocked(String fromAccountId, String toAccountId, long amountCents, String note) {
        validateTransfer(fromAccountId, toAccountId, amountCents);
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

        String txId = nextTxId();
        long now = System.currentTimeMillis();
        String safeNote = note == null ? "" : note;
        addEntryLocked(new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, now, safeNote));
        addEntryLocked(new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, now, safeNote));
        auditCache.put(txId,
                (txId + ":" + fromAccountId + "->" + toAccountId + ":" + amountCents)
                        .getBytes(StandardCharsets.UTF_8));
        return txId;
    }

    private static void validateTransfer(String from, String to, long amountCents) {
        if (from == null || to == null || from.isBlank() || to.isBlank()) {
            throw new IllegalArgumentException("account ids required");
        }
        if (from.equals(to)) {
            throw new IllegalArgumentException("self-transfer is not allowed");
        }
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
    }

    private String nextTxId() {
        return String.format("tx-%012d", ++txSeq);
    }

    private void addEntryLocked(LedgerEntry entry) {
        entriesByAccount
                .computeIfAbsent(entry.accountId(), k -> new TreeMap<>())
                .put(new EntryKey(entry.timestampMs(), entry.txId()), entry);
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }
        lock.lock();
        try {
            List<String> existing = committedBatches.get(batchId);
            if (existing != null) {
                return List.copyOf(existing);
            }
            // Pre-validate and simulate the entire batch (including chained transfers)
            // before any state change, guaranteeing all-or-nothing semantics.
            Map<String, Long> trial = new HashMap<>();
            for (TransferInstruction ins : instructions) {
                if (ins == null) {
                    throw new IllegalArgumentException("instruction required");
                }
                validateTransfer(ins.fromAccountId(), ins.toAccountId(), ins.amountCents());
                Account from = accounts.get(ins.fromAccountId());
                Account to = accounts.get(ins.toAccountId());
                if (from == null || to == null) {
                    throw new LedgerException("Account not found");
                }
                long fromBalance = trial.getOrDefault(ins.fromAccountId(), from.balanceCents);
                if (fromBalance < ins.amountCents()) {
                    throw new LedgerException("Insufficient balance");
                }
                long toBalance = trial.getOrDefault(ins.toAccountId(), to.balanceCents);
                trial.put(ins.fromAccountId(), fromBalance - ins.amountCents());
                trial.put(ins.toAccountId(), toBalance + ins.amountCents());
            }

            List<String> txIds = new ArrayList<>(instructions.size());
            for (TransferInstruction ins : instructions) {
                txIds.add(transferLocked(
                        ins.fromAccountId(), ins.toAccountId(), ins.amountCents(), ins.note()));
            }
            List<String> result = List.copyOf(txIds);
            committedBatches.put(batchId, result);
            return result;
        } finally {
            lock.unlock();
        }
    }

    public String recordEntryForTesting(
            String accountId,
            String counterpartyId,
            long deltaCents,
            long timestampMs,
            String note
    ) {
        lock.lock();
        try {
            String txId = nextTxId();
            addEntryLocked(new LedgerEntry(
                    txId, accountId, counterpartyId, deltaCents, timestampMs,
                    note == null ? "" : note));
            return txId;
        } finally {
            lock.unlock();
        }
    }

    private static EntryKey parseCursor(String cursor) {
        if (!CURSOR_PATTERN.matcher(cursor).matches()) {
            throw new IllegalArgumentException("invalid cursor: " + cursor);
        }
        int sep = cursor.indexOf(':');
        try {
            long ts = Long.parseLong(cursor.substring(0, sep));
            String txId = cursor.substring(sep + 1);
            return new EntryKey(ts, txId);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid cursor: " + cursor, e);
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
        EntryKey cursorKey = (cursor == null || cursor.isEmpty()) ? null : parseCursor(cursor);
        lock.lock();
        try {
            NavigableMap<EntryKey, LedgerEntry> map = entriesByAccount.get(accountId);
            if (map == null || map.isEmpty()) {
                return new PageResult(List.of(), null);
            }
            EntryKey upper = new EntryKey(toEpochMs, MAX_TX_ID);
            Map.Entry<EntryKey, LedgerEntry> pivot;
            if (cursorKey != null && cursorKey.compareTo(upper) <= 0) {
                // Keyset cursor is exclusive: resume strictly before the last key returned.
                pivot = map.lowerEntry(cursorKey);
            } else {
                pivot = map.floorEntry(upper);
            }

            List<LedgerEntry> items = new ArrayList<>(Math.min(limit, 64));
            while (pivot != null && items.size() < limit) {
                EntryKey key = pivot.getKey();
                if (key.timestampMs < fromEpochMs) {
                    break;
                }
                items.add(pivot.getValue());
                pivot = map.lowerEntry(key);
            }
            String nextCursor = null;
            if (!items.isEmpty() && pivot != null && pivot.getKey().timestampMs >= fromEpochMs) {
                LedgerEntry last = items.get(items.size() - 1);
                nextCursor = last.timestampMs() + ":" + last.txId();
            }
            return new PageResult(items, nextCursor);
        } finally {
            lock.unlock();
        }
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }
}
