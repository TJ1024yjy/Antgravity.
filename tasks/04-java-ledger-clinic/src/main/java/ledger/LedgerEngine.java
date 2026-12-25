package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Legacy ledger engine exhibiting classic production bugs:
 * - AB-BA lock ordering deadlock under concurrent bidirectional transfers
 * - Non-atomic, non-idempotent settlement batches
 * - O(N log N) full-scan ledger query with fragile offset pagination
 * - Unbounded audit cache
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

    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final List<LedgerEntry> allEntries = Collections.synchronizedList(new ArrayList<>());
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
        synchronized (acc) {
            return acc.balanceCents;
        }
    }

    public long getTotalSystemBalance() {
        long sum = 0;
        for (Account acc : accounts.values()) {
            synchronized (acc) {
                sum += acc.balanceCents;
            }
        }
        return sum;
    }

    public String transfer(String fromAccountId, String toAccountId, long amountCents, String note) {
        if (fromAccountId == null || toAccountId == null) {
            throw new IllegalArgumentException("account ids required");
        }
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
        Account from = accounts.get(fromAccountId);
        Account to = accounts.get(toAccountId);
        if (from == null || to == null) {
            throw new LedgerException("Account not found");
        }

        // Classic AB-BA deadlock bug: locks from then to without canonical ordering
        synchronized (from) {
            try {
                Thread.sleep(0, 50_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            synchronized (to) {
                if (from.balanceCents < amountCents) {
                    throw new LedgerException("Insufficient balance");
                }
                from.balanceCents -= amountCents;
                to.balanceCents += amountCents;
            }
        }

        String txId = String.format("tx-%012d", txSeq.incrementAndGet());
        long now = System.currentTimeMillis();
        String safeNote = note == null ? "" : note;
        allEntries.add(new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, now, safeNote));
        allEntries.add(new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, now, safeNote));
        auditCache.put(txId, (txId + ":" + fromAccountId + "->" + toAccountId + ":" + amountCents).getBytes(StandardCharsets.UTF_8));
        return txId;
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        // Bug: non-atomic, non-idempotent!
        List<String> txIds = new ArrayList<>();
        for (TransferInstruction ins : instructions) {
            txIds.add(transfer(ins.fromAccountId(), ins.toAccountId(), ins.amountCents(), ins.note()));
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
        String txId = String.format("tx-%012d", txSeq.incrementAndGet());
        allEntries.add(new LedgerEntry(txId, accountId, counterpartyId, deltaCents, timestampMs, note == null ? "" : note));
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
        // Bug: linear full scan of all accounts' entries + fragile offset cursor
        List<LedgerEntry> matched = new ArrayList<>();
        synchronized (allEntries) {
            for (LedgerEntry e : allEntries) {
                if (e.accountId().equals(accountId)
                        && e.timestampMs() >= fromEpochMs
                        && e.timestampMs() <= toEpochMs) {
                    matched.add(e);
                }
            }
        }
        matched.sort(Comparator.comparingLong(LedgerEntry::timestampMs).reversed()
                .thenComparing(LedgerEntry::txId, Comparator.reverseOrder()));

        int offset = 0;
        if (cursor != null && !cursor.isEmpty()) {
            offset = Integer.parseInt(cursor);
        }
        int end = Math.min(offset + limit, matched.size());
        List<LedgerEntry> page = offset >= matched.size()
                ? List.of()
                : new ArrayList<>(matched.subList(offset, end));
        String nextCursor = end < matched.size() ? String.valueOf(end) : null;
        return new PageResult(page, nextCursor);
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }
}
