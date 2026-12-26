package ledger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Ledger engine with canonical account locking, atomic settlement batches,
 * idempotent batch replay and indexed keyset pagination.
 */
public class LedgerEngine {
    static final class Account {
        final String id;
        long balanceCents;
        final ReentrantLock lock = new ReentrantLock();

        Account(String id, long balanceCents) {
            this.id = id;
            this.balanceCents = balanceCents;
        }
    }

    private record EntryKey(long timestampMs, String txId) implements Comparable<EntryKey> {
        @Override
        public int compareTo(EntryKey other) {
            int byTimestamp = Long.compare(timestampMs, other.timestampMs);
            if (byTimestamp != 0) {
                return byTimestamp;
            }
            return txId.compareTo(other.txId);
        }
    }

    private static final class AccountLedger {
        final ReentrantLock lock = new ReentrantLock();
        final TreeMap<EntryKey, LedgerEntry> entries = new TreeMap<>();
    }

    private static final int BATCH_LOCK_STRIPES = 64;
    private static final String HIGH_TX_ID = Character.toString(Character.MAX_VALUE);

    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AccountLedger> accountLedgers = new ConcurrentHashMap<>();
    private final List<LedgerEntry> allEntries = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, List<String>> completedBatches = new ConcurrentHashMap<>();
    private final Object[] batchLocks;
    private final AuditCache auditCache;
    private final AtomicLong txSeq = new AtomicLong(0);

    public LedgerEngine() {
        this(1024);
    }

    public LedgerEngine(int maxAuditEntries) {
        this.auditCache = new AuditCache(maxAuditEntries);
        this.batchLocks = new Object[BATCH_LOCK_STRIPES];
        for (int i = 0; i < BATCH_LOCK_STRIPES; i++) {
            batchLocks[i] = new Object();
        }
    }

    public void createAccount(String accountId, long initialBalanceCents) {
        if (accountId == null || accountId.isBlank()) {
            throw new IllegalArgumentException("accountId required");
        }
        if (initialBalanceCents < 0) {
            throw new IllegalArgumentException("initialBalanceCents must be >= 0");
        }
        // Do not replace a live Account object: doing so would bypass locks held
        // by concurrent transfers. Re-creating an existing id is an idempotent no-op.
        accounts.putIfAbsent(accountId, new Account(accountId, initialBalanceCents));
    }

    public long getBalance(String accountId) {
        Account acc = requireAccount(accountId);
        acc.lock.lock();
        try {
            return acc.balanceCents;
        } finally {
            acc.lock.unlock();
        }
    }

    public long getTotalSystemBalance() {
        long sum = 0;
        for (Account acc : accounts.values()) {
            acc.lock.lock();
            try {
                sum += acc.balanceCents;
            } finally {
                acc.lock.unlock();
            }
        }
        return sum;
    }

    public String transfer(
            String fromAccountId,
            String toAccountId,
            long amountCents,
            String note
    ) {
        TransferInstruction instruction =
                new TransferInstruction(fromAccountId, toAccountId, amountCents, note);
        return executeTransfers(List.of(instruction)).get(0);
    }

    public List<String> applySettlementBatch(
            String batchId,
            List<TransferInstruction> instructions
    ) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }

        List<String> completed = completedBatches.get(batchId);
        if (completed != null) {
            return new ArrayList<>(completed);
        }

        Object batchLock = batchLocks[Math.floorMod(batchId.hashCode(), BATCH_LOCK_STRIPES)];
        synchronized (batchLock) {
            completed = completedBatches.get(batchId);
            if (completed != null) {
                return new ArrayList<>(completed);
            }

            // A failed batch throws before this put, so the same id can be retried
            // after balances are topped up.
            List<String> txIds = executeTransfers(instructions);
            List<String> immutableIds = List.copyOf(txIds);
            completedBatches.put(batchId, immutableIds);
            return new ArrayList<>(immutableIds);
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
        LedgerEntry entry = new LedgerEntry(
                txId,
                accountId,
                counterpartyId,
                deltaCents,
                timestampMs,
                note == null ? "" : note
        );
        appendEntry(entry);
        return txId;
    }

    public PageResult queryLedger(
            String accountId,
            long fromEpochMs,
            long toEpochMs,
            String cursor,
            int limit
    ) {
        if (accountId == null || accountId.isBlank()) {
            throw new IllegalArgumentException("accountId required");
        }
        if (limit < 1 || limit > 200) {
            throw new IllegalArgumentException("limit out of bounds");
        }

        EntryKey cursorKey = decodeCursor(cursor);
        if (fromEpochMs > toEpochMs
                || (cursorKey != null && cursorKey.timestampMs() < fromEpochMs)) {
            return new PageResult(List.of(), null);
        }

        AccountLedger ledger = accountLedgers.get(accountId);
        if (ledger == null) {
            return new PageResult(List.of(), null);
        }

        EntryKey lowerKey = new EntryKey(fromEpochMs, "");
        EntryKey timeUpperKey = new EntryKey(toEpochMs, HIGH_TX_ID);

        ledger.lock.lock();
        try {
            NavigableMap<EntryKey, LedgerEntry> map =
                    ledger.entries.tailMap(lowerKey, true);

            if (cursorKey != null && cursorKey.timestampMs() <= toEpochMs) {
                // Keyset pagination: cursor is the previous page's final key and
                // the next page must be strictly older in DESC order.
                map = map.headMap(cursorKey, false);
            } else {
                map = map.headMap(timeUpperKey, true);
            }

            Iterator<Map.Entry<EntryKey, LedgerEntry>> iterator =
                    map.descendingMap().entrySet().iterator();
            List<LedgerEntry> page = new ArrayList<>(limit);

            while (iterator.hasNext() && page.size() < limit) {
                page.add(iterator.next().getValue());
            }

            String nextCursor = null;
            if (iterator.hasNext() && !page.isEmpty()) {
                LedgerEntry last = page.get(page.size() - 1);
                nextCursor = encodeCursor(last.timestampMs(), last.txId());
            }

            return new PageResult(page, nextCursor);
        } finally {
            ledger.lock.unlock();
        }
    }

    public int getAuditCacheSize() {
        return auditCache.size();
    }

    public byte[] getAuditPayload(String txId) {
        return auditCache.get(txId);
    }

    private Account requireAccount(String accountId) {
        if (accountId == null) {
            throw new IllegalArgumentException("accountId required");
        }
        Account account = accounts.get(accountId);
        if (account == null) {
            throw new LedgerException("Account not found: " + accountId);
        }
        return account;
    }

    private String nextTxId() {
        return String.format("tx-%012d", txSeq.incrementAndGet());
    }

    private void validateInstruction(TransferInstruction instruction) {
        if (instruction == null) {
            throw new IllegalArgumentException("transfer instruction required");
        }
        if (instruction.fromAccountId() == null || instruction.toAccountId() == null) {
            throw new IllegalArgumentException("account ids required");
        }
        if (instruction.fromAccountId().isBlank() || instruction.toAccountId().isBlank()) {
            throw new IllegalArgumentException("account ids required");
        }
        if (instruction.amountCents() <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
        if (instruction.fromAccountId().equals(instruction.toAccountId())) {
            throw new IllegalArgumentException("self transfer is not allowed");
        }
    }

    private List<String> executeTransfers(List<TransferInstruction> instructions) {
        if (instructions == null || instructions.isEmpty()) {
            return new ArrayList<>();
        }

        TreeSet<String> orderedAccountIds = new TreeSet<>();
        for (TransferInstruction instruction : instructions) {
            validateInstruction(instruction);
            orderedAccountIds.add(instruction.fromAccountId());
            orderedAccountIds.add(instruction.toAccountId());
        }

        List<Account> lockedAccounts = new ArrayList<>(orderedAccountIds.size());
        for (String accountId : orderedAccountIds) {
            Account account = requireAccount(accountId);
            account.lock.lock();
            lockedAccounts.add(account);
        }

        try {
            Map<String, Long> projectedBalances = new HashMap<>();
            for (Account account : lockedAccounts) {
                projectedBalances.put(account.id, account.balanceCents);
            }

            // Validate the whole chain against projected in-batch balances before
            // mutating any account. A failure here leaves all balances untouched.
            for (TransferInstruction instruction : instructions) {
                long fromBalance = projectedBalances.get(instruction.fromAccountId());
                if (fromBalance < instruction.amountCents()) {
                    throw new LedgerException("Insufficient balance");
                }
                projectedBalances.put(
                        instruction.fromAccountId(),
                        fromBalance - instruction.amountCents()
                );
                projectedBalances.merge(
                        instruction.toAccountId(),
                        instruction.amountCents(),
                        Long::sum
                );
            }

            List<String> txIds = new ArrayList<>(instructions.size());
            for (TransferInstruction instruction : instructions) {
                Account from = accounts.get(instruction.fromAccountId());
                Account to = accounts.get(instruction.toAccountId());
                long amount = instruction.amountCents();
                long timestamp = System.currentTimeMillis();
                String txId = nextTxId();
                String note = instruction.note() == null ? "" : instruction.note();

                from.balanceCents -= amount;
                to.balanceCents += amount;

                appendEntry(new LedgerEntry(
                        txId,
                        from.id,
                        to.id,
                        -amount,
                        timestamp,
                        note
                ));
                appendEntry(new LedgerEntry(
                        txId,
                        to.id,
                        from.id,
                        amount,
                        timestamp,
                        note
                ));

                auditCache.put(
                        txId,
                        (txId + ":" + from.id + "->" + to.id + ":" + amount)
                                .getBytes(StandardCharsets.UTF_8)
                );
                txIds.add(txId);
            }

            return txIds;
        } finally {
            for (int i = lockedAccounts.size() - 1; i >= 0; i--) {
                lockedAccounts.get(i).lock.unlock();
            }
        }
    }

    private void appendEntry(LedgerEntry entry) {
        allEntries.add(entry);
        AccountLedger ledger =
                accountLedgers.computeIfAbsent(entry.accountId(), ignored -> new AccountLedger());
        ledger.lock.lock();
        try {
            ledger.entries.put(
                    new EntryKey(entry.timestampMs(), entry.txId()),
                    entry
            );
        } finally {
            ledger.lock.unlock();
        }
    }

    private String encodeCursor(long timestampMs, String txId) {
        String raw = timestampMs + "\n" + txId;
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private EntryKey decodeCursor(String cursor) {
        if (cursor == null || cursor.isEmpty()) {
            return null;
        }
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(cursor);
            String raw = new String(decoded, StandardCharsets.UTF_8);
            int separator = raw.indexOf('\n');
            if (separator <= 0 || separator == raw.length() - 1) {
                throw new IllegalArgumentException("invalid cursor payload");
            }
            long timestampMs = Long.parseLong(raw.substring(0, separator));
            String txId = raw.substring(separator + 1);
            if (txId.isBlank()) {
                throw new IllegalArgumentException("invalid cursor txId");
            }
            return new EntryKey(timestampMs, txId);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("invalid cursor", e);
        }
    }
}
