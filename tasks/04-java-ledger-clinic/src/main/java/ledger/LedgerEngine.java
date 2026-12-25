package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe, deadlock-free ledger engine with atomic idempotent settlement batches
 * and indexed keyset-paginated queries.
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

    private record IndexKey(long timestampMs, String txId) {}

    private static final Comparator<IndexKey> KEY_COMPARATOR =
            Comparator.comparingLong(IndexKey::timestampMs).thenComparing(IndexKey::txId);
    private static final String MAX_TX_SENTINEL = "\uFFFF\uFFFF\uFFFF";

    private final Object lock = new Object();
    private final Map<String, Account> accounts = new HashMap<>();
    private final ConcurrentHashMap<String, TreeMap<IndexKey, LedgerEntry>> indexByAccount = new ConcurrentHashMap<>();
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
        validateTransferParams(fromAccountId, toAccountId, amountCents);
        String txId;
        LedgerEntry fromEntry;
        LedgerEntry toEntry;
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

            txId = nextTxId();
            long now = System.currentTimeMillis();
            String safeNote = note == null ? "" : note;
            fromEntry = new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, now, safeNote);
            toEntry = new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, now, safeNote);
            addToIndex(fromEntry);
            addToIndex(toEntry);
        }
        auditCache.put(txId, buildAuditPayload(txId, fromAccountId, toAccountId, amountCents));
        return txId;
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }

        List<String> txIds;
        List<LedgerEntry> entriesToIndex = new ArrayList<>();
        List<String[]> auditRecords = new ArrayList<>();

        synchronized (lock) {
            List<String> existing = completedBatches.get(batchId);
            if (existing != null) {
                return new ArrayList<>(existing);
            }

            // Simulate all instructions on temporary balances for atomic validation.
            Map<String, Long> simulated = new HashMap<>();
            for (TransferInstruction ins : instructions) {
                if (ins == null) {
                    throw new IllegalArgumentException("null instruction");
                }
                String fromId = ins.fromAccountId();
                String toId = ins.toAccountId();
                long amount = ins.amountCents();
                validateTransferParams(fromId, toId, amount);

                Account fromAcc = accounts.get(fromId);
                Account toAcc = accounts.get(toId);
                if (fromAcc == null || toAcc == null) {
                    throw new LedgerException("Account not found: " + (fromAcc == null ? fromId : toId));
                }

                long fromBal = simulated.computeIfAbsent(fromId, k -> fromAcc.balanceCents);
                long toBal = simulated.computeIfAbsent(toId, k -> toAcc.balanceCents);
                if (fromBal < amount) {
                    throw new LedgerException("Insufficient balance in batch for account: " + fromId);
                }
                simulated.put(fromId, fromBal - amount);
                simulated.put(toId, toBal + amount);
            }

            // Commit all simulated balances atomically.
            for (Map.Entry<String, Long> e : simulated.entrySet()) {
                accounts.get(e.getKey()).balanceCents = e.getValue();
            }

            txIds = new ArrayList<>(instructions.size());
            long now = System.currentTimeMillis();
            for (TransferInstruction ins : instructions) {
                String txId = nextTxId();
                String safeNote = ins.note() == null ? "" : ins.note();
                entriesToIndex.add(new LedgerEntry(txId, ins.fromAccountId(), ins.toAccountId(), -ins.amountCents(), now, safeNote));
                entriesToIndex.add(new LedgerEntry(txId, ins.toAccountId(), ins.fromAccountId(), ins.amountCents(), now, safeNote));
                txIds.add(txId);
                auditRecords.add(new String[]{txId, buildAuditString(txId, ins.fromAccountId(), ins.toAccountId(), ins.amountCents())});
            }
            for (LedgerEntry entry : entriesToIndex) {
                addToIndex(entry);
            }
            completedBatches.put(batchId, List.copyOf(txIds));
        }

        for (String[] pair : auditRecords) {
            auditCache.put(pair[0], pair[1].getBytes(StandardCharsets.UTF_8));
        }
        return new ArrayList<>(txIds);
    }

    public String recordEntryForTesting(
            String accountId,
            String counterpartyId,
            long deltaCents,
            long timestampMs,
            String note
    ) {
        String txId = nextTxId();
        LedgerEntry entry = new LedgerEntry(txId, accountId, counterpartyId, deltaCents, timestampMs, note == null ? "" : note);
        addToIndex(entry);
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

        TreeMap<IndexKey, LedgerEntry> tree = accountIndex(accountId);
        List<LedgerEntry> page = new ArrayList<>(limit);

        // Snapshot a consistent view under per-account tree lock (index mutations use tree lock too).
        synchronized (tree) {
            NavigableMap<IndexKey, LedgerEntry> desc = tree.descendingMap();

            IndexKey upperKey;
            boolean upperInclusive;
            if (cursor != null && !cursor.isEmpty()) {
                upperKey = decodeCursor(cursor);
                upperInclusive = false; // strictly after cursor position
            } else {
                upperKey = new IndexKey(toEpochMs, MAX_TX_SENTINEL);
                upperInclusive = true;
            }

            // Collect limit + 1 items to detect whether another page exists.
            NavigableMap<IndexKey, LedgerEntry> tail = desc.tailMap(upperKey, upperInclusive);
            for (LedgerEntry e : tail.values()) {
                if (e.timestampMs() < fromEpochMs) {
                    break; // sorted descending by timestamp; nothing further matches
                }
                if (e.timestampMs() <= toEpochMs) {
                    page.add(e);
                    if (page.size() > limit) {
                        break;
                    }
                }
            }
        }

        String nextCursor = null;
        if (page.size() > limit) {
            LedgerEntry lastKept = page.get(limit - 1);
            nextCursor = encodeCursor(lastKept.timestampMs(), lastKept.txId());
            page = new ArrayList<>(page.subList(0, limit));
        }
        return new PageResult(List.copyOf(page), nextCursor);
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }

    // ---------------- Internal helpers ----------------

    private void validateTransferParams(String fromId, String toId, long amount) {
        if (fromId == null || toId == null) {
            throw new IllegalArgumentException("account ids required");
        }
        if (amount <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
        if (fromId.equals(toId)) {
            throw new IllegalArgumentException("self transfer is not allowed");
        }
    }

    private String nextTxId() {
        return String.format("tx-%012d", txSeq.incrementAndGet());
    }

    private TreeMap<IndexKey, LedgerEntry> accountIndex(String accountId) {
        return indexByAccount.computeIfAbsent(accountId, k -> new TreeMap<>(KEY_COMPARATOR));
    }

    private void addToIndex(LedgerEntry entry) {
        TreeMap<IndexKey, LedgerEntry> tree = accountIndex(entry.accountId());
        synchronized (tree) {
            tree.put(new IndexKey(entry.timestampMs(), entry.txId()), entry);
        }
    }

    private static String buildAuditString(String txId, String from, String to, long amount) {
        return txId + ":" + from + "->" + to + ":" + amount;
    }

    private static byte[] buildAuditPayload(String txId, String from, String to, long amount) {
        return buildAuditString(txId, from, to, amount).getBytes(StandardCharsets.UTF_8);
    }

    private static String encodeCursor(long ts, String txId) {
        String raw = ts + "|" + txId;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private static IndexKey decodeCursor(String cursor) {
        try {
            byte[] bytes = Base64.getUrlDecoder().decode(cursor);
            String raw = new String(bytes, StandardCharsets.UTF_8);
            int sep = raw.indexOf('|');
            if (sep <= 0 || sep == raw.length() - 1) {
                throw new IllegalArgumentException("invalid cursor format");
            }
            String tsPart = raw.substring(0, sep);
            if (!tsPart.matches("-?\\d+")) {
                throw new IllegalArgumentException("invalid cursor timestamp");
            }
            long ts = Long.parseLong(tsPart);
            String txId = raw.substring(sep + 1);
            return new IndexKey(ts, txId);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("invalid cursor", e);
        }
    }
}
