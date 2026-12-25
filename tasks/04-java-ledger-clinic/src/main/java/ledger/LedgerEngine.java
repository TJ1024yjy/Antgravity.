package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe ledger engine with ordered locking, atomic idempotent batches,
 * and indexed keyset-paginated ledger queries.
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

    private static final Comparator<LedgerEntry> ENTRY_ORDER = (a, b) -> {
        int c = Long.compare(a.timestampMs(), b.timestampMs());
        if (c != 0) {
            return c;
        }
        return a.txId().compareTo(b.txId());
    };

    private static final String MAX_TX_ID = "\uFFFF".repeat(16);
    private static final String CURSOR_PREFIX = "v1:";

    private static final class CursorPosition {
        final long timestampMs;
        final String txId;

        CursorPosition(long timestampMs, String txId) {
            this.timestampMs = timestampMs;
            this.txId = txId;
        }
    }

    private final Object lock = new Object();
    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final Map<String, TreeSet<LedgerEntry>> entriesByAccount = new HashMap<>();
    private final Map<String, List<String>> completedBatches = new HashMap<>();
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
        synchronized (lock) {
            accounts.put(accountId, new Account(accountId, initialBalanceCents));
        }
    }

    public long getBalance(String accountId) {
        synchronized (lock) {
            Account acc = accounts.get(accountId);
            if (acc == null) {
                throw new LedgerException("Account not found: " + accountId);
            }
            return acc.balanceCents;
        }
    }

    public long getTotalSystemBalance() {
        synchronized (lock) {
            long sum = 0;
            for (Account acc : accounts.values()) {
                sum += acc.balanceCents;
            }
            return sum;
        }
    }

    public String transfer(String fromAccountId, String toAccountId, long amountCents, String note) {
        if (fromAccountId == null || toAccountId == null) {
            throw new IllegalArgumentException("account ids required");
        }
        if (fromAccountId.equals(toAccountId)) {
            throw new IllegalArgumentException("self transfer not allowed");
        }
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
        synchronized (lock) {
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

            String txId = nextTxIdLocked();
            long now = System.currentTimeMillis();
            String safeNote = note == null ? "" : note;
            insertEntryLocked(new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, now, safeNote));
            insertEntryLocked(new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, now, safeNote));
            auditCache.put(
                    txId,
                    (txId + ":" + fromAccountId + "->" + toAccountId + ":" + amountCents)
                            .getBytes(StandardCharsets.UTF_8));
            return txId;
        }
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }
        synchronized (lock) {
            List<String> already = completedBatches.get(batchId);
            if (already != null) {
                return new ArrayList<>(already);
            }

            // Simulate the whole batch against working balances before touching state.
            Map<String, Long> working = new HashMap<>();
            for (TransferInstruction ins : instructions) {
                if (ins == null) {
                    throw new IllegalArgumentException("instruction required");
                }
                String fromId = ins.fromAccountId();
                String toId = ins.toAccountId();
                if (fromId == null || toId == null) {
                    throw new IllegalArgumentException("account ids required");
                }
                if (fromId.equals(toId)) {
                    throw new IllegalArgumentException("self transfer not allowed");
                }
                if (ins.amountCents() <= 0) {
                    throw new IllegalArgumentException("amount must be positive");
                }
                Account fromAcc = accounts.get(fromId);
                Account toAcc = accounts.get(toId);
                if (fromAcc == null || toAcc == null) {
                    throw new LedgerException("Account not found");
                }
                long fromBal = working.computeIfAbsent(fromId, k -> fromAcc.balanceCents);
                long toBal = working.computeIfAbsent(toId, k -> toAcc.balanceCents);
                if (fromBal < ins.amountCents()) {
                    throw new LedgerException("Insufficient balance");
                }
                working.put(fromId, fromBal - ins.amountCents());
                working.put(toId, toBal + ins.amountCents());
            }

            // All instructions valid: commit balances, entries and idempotency record atomically.
            for (Map.Entry<String, Long> entry : working.entrySet()) {
                Account acc = accounts.get(entry.getKey());
                acc.balanceCents = entry.getValue();
            }
            List<String> txIds = new ArrayList<>(instructions.size());
            long now = System.currentTimeMillis();
            for (TransferInstruction ins : instructions) {
                String txId = nextTxIdLocked();
                txIds.add(txId);
                String safeNote = ins.note() == null ? "" : ins.note();
                insertEntryLocked(new LedgerEntry(
                        txId, ins.fromAccountId(), ins.toAccountId(), -ins.amountCents(), now, safeNote));
                insertEntryLocked(new LedgerEntry(
                        txId, ins.toAccountId(), ins.fromAccountId(), ins.amountCents(), now, safeNote));
                auditCache.put(
                        txId,
                        (txId + ":" + ins.fromAccountId() + "->" + ins.toAccountId() + ":" + ins.amountCents())
                                .getBytes(StandardCharsets.UTF_8));
            }
            completedBatches.put(batchId, List.copyOf(txIds));
            return new ArrayList<>(txIds);
        }
    }

    public String recordEntryForTesting(
            String accountId,
            String counterpartyId,
            long deltaCents,
            long timestampMs,
            String note
    ) {
        synchronized (lock) {
            String txId = nextTxIdLocked();
            insertEntryLocked(new LedgerEntry(
                    txId,
                    accountId,
                    counterpartyId,
                    deltaCents,
                    timestampMs,
                    note == null ? "" : note));
            return txId;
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
        CursorPosition pos = null;
        if (cursor != null && !cursor.isEmpty()) {
            pos = decodeCursor(cursor);
        }
        synchronized (lock) {
            TreeSet<LedgerEntry> set = entriesByAccount.get(accountId);
            if (set == null || fromEpochMs > toEpochMs) {
                return new PageResult(List.of(), null);
            }
            LedgerEntry lower = new LedgerEntry("", accountId, "", 0L, fromEpochMs, "");
            LedgerEntry upper = new LedgerEntry(MAX_TX_ID, accountId, "", 0L, toEpochMs, "");
            NavigableSet<LedgerEntry> range = set.subSet(lower, true, upper, true);
            if (pos != null) {
                LedgerEntry cursorKey = new LedgerEntry(pos.txId, accountId, "", 0L, pos.timestampMs, "");
                range = range.headSet(cursorKey, false);
            }
            List<LedgerEntry> page = new ArrayList<>(limit);
            Iterator<LedgerEntry> it = range.descendingIterator();
            LedgerEntry last = null;
            while (it.hasNext() && page.size() < limit) {
                last = it.next();
                page.add(last);
            }
            String nextCursor = (last != null && it.hasNext()) ? encodeCursor(last) : null;
            return new PageResult(page, nextCursor);
        }
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }

    private String nextTxIdLocked() {
        return String.format("tx-%012d", txSeq.incrementAndGet());
    }

    private void insertEntryLocked(LedgerEntry entry) {
        entriesByAccount
                .computeIfAbsent(entry.accountId(), k -> new TreeSet<>(ENTRY_ORDER))
                .add(entry);
    }

    private static String encodeCursor(LedgerEntry entry) {
        String raw = entry.timestampMs() + "\n" + entry.txId();
        String encoded = Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        return CURSOR_PREFIX + encoded;
    }

    private static CursorPosition decodeCursor(String cursor) {
        if (cursor == null || !cursor.startsWith(CURSOR_PREFIX)) {
            throw new IllegalArgumentException("invalid cursor");
        }
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(cursor.substring(CURSOR_PREFIX.length()));
            String raw = new String(decoded, StandardCharsets.UTF_8);
            int nl = raw.indexOf('\n');
            if (nl <= 0 || nl == raw.length() - 1) {
                throw new IllegalArgumentException("invalid cursor");
            }
            long ts = Long.parseLong(raw.substring(0, nl));
            String txId = raw.substring(nl + 1);
            if (txId.isEmpty()) {
                throw new IllegalArgumentException("invalid cursor");
            }
            return new CursorPosition(ts, txId);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("invalid cursor", e);
        }
    }
}
