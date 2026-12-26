package ledger;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe ledger engine with:
 * - Deadlock-free canonical lock ordering across transfers and atomic settlement batches
 * - Linearizable total system balance snapshots
 * - All-or-nothing, idempotent settlement batches with chained intra-batch transfers
 * - Per-account TreeMap index with stable (timestampMs DESC, txId DESC) keyset cursor pagination
 * - Bounded LRU audit cache
 *
 * Lock hierarchy (strict order, never acquired in reverse):
 *   Level 0: per-batchId single-flight lock (batchLocks)
 *   Level 1: balanceRwLock (readLock for transfers/batches, writeLock for createAccount/getTotalSystemBalance)
 *   Level 2: Account.lock in strictly ascending accountId lexicographical order
 *   Level 3: AccountLedger.rwLock (single account at a time)
 *   Level 4: AuditCache internal lock (leaf)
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

    private record EntryKey(long timestampMs, String txId) {}

    private static final Comparator<EntryKey> ENTRY_KEY_DESC = (a, b) -> {
        int cmp = Long.compare(b.timestampMs(), a.timestampMs());
        if (cmp != 0) {
            return cmp;
        }
        return b.txId().compareTo(a.txId());
    };

    private static final class AccountLedger {
        private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
        private final TreeMap<EntryKey, LedgerEntry> entries = new TreeMap<>(ENTRY_KEY_DESC);

        void add(LedgerEntry entry) {
            EntryKey key = new EntryKey(entry.timestampMs(), entry.txId());
            rwLock.writeLock().lock();
            try {
                entries.put(key, entry);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        PageResult query(long fromEpochMs, long toEpochMs, EntryKey cursorKey, int limit) {
            rwLock.readLock().lock();
            try {
                NavigableMap<EntryKey, LedgerEntry> view;
                if (cursorKey != null && cursorKey.timestampMs() <= toEpochMs) {
                    view = entries.tailMap(cursorKey, false);
                } else if (toEpochMs == Long.MAX_VALUE) {
                    view = entries;
                } else {
                    view = entries.tailMap(new EntryKey(toEpochMs + 1, ""), false);
                }

                List<LedgerEntry> page = new ArrayList<>(Math.min(limit, 32));
                boolean hasMore = false;
                for (LedgerEntry entry : view.values()) {
                    long ts = entry.timestampMs();
                    if (ts < fromEpochMs) {
                        break;
                    }
                    if (ts > toEpochMs) {
                        continue;
                    }
                    if (page.size() == limit) {
                        hasMore = true;
                        break;
                    }
                    page.add(entry);
                }

                String nextCursor = null;
                if (hasMore && !page.isEmpty()) {
                    LedgerEntry last = page.get(page.size() - 1);
                    nextCursor = encodeCursor(last.timestampMs(), last.txId());
                }
                return new PageResult(Collections.unmodifiableList(page), nextCursor);
            } finally {
                rwLock.readLock().unlock();
            }
        }
    }

    private static final class BatchLock {
        final ReentrantLock lock = new ReentrantLock();
        int waiters = 0;
    }

    private static final Base64.Encoder CURSOR_ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder CURSOR_DECODER = Base64.getUrlDecoder();

    private final ReentrantReadWriteLock balanceRwLock = new ReentrantReadWriteLock();
    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AccountLedger> ledgers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<String>> committedBatches = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, BatchLock> batchLocks = new ConcurrentHashMap<>();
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
        balanceRwLock.writeLock().lock();
        try {
            Account existing = accounts.get(accountId);
            if (existing != null) {
                existing.balanceCents = initialBalanceCents;
            } else {
                accounts.put(accountId, new Account(accountId, initialBalanceCents));
            }
        } finally {
            balanceRwLock.writeLock().unlock();
        }
    }

    public long getBalance(String accountId) {
        if (accountId == null) {
            throw new LedgerException("Account not found: null");
        }
        balanceRwLock.readLock().lock();
        try {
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
        } finally {
            balanceRwLock.readLock().unlock();
        }
    }

    public long getTotalSystemBalance() {
        balanceRwLock.writeLock().lock();
        try {
            long sum = 0;
            for (Account acc : accounts.values()) {
                sum += acc.balanceCents;
            }
            return sum;
        } finally {
            balanceRwLock.writeLock().unlock();
        }
    }

    public String transfer(String fromAccountId, String toAccountId, long amountCents, String note) {
        validateTransferArgs(fromAccountId, toAccountId, amountCents);
        String safeNote = note == null ? "" : note;

        balanceRwLock.readLock().lock();
        try {
            Account from = accounts.get(fromAccountId);
            Account to = accounts.get(toAccountId);
            if (from == null || to == null) {
                throw new LedgerException("Account not found");
            }

            Account first = from.id.compareTo(to.id) < 0 ? from : to;
            Account second = first == from ? to : from;

            first.lock.lock();
            try {
                second.lock.lock();
                try {
                    if (from.balanceCents < amountCents) {
                        throw new LedgerException("Insufficient balance");
                    }
                    long newToBalance = addBalanceExact(to.balanceCents, amountCents, toAccountId);
                    from.balanceCents -= amountCents;
                    to.balanceCents = newToBalance;

                    String txId = nextTxId();
                    long now = System.currentTimeMillis();
                    recordTransferArtifacts(txId, fromAccountId, toAccountId, amountCents, now, safeNote);
                    return txId;
                } finally {
                    second.lock.unlock();
                }
            } finally {
                first.lock.unlock();
            }
        } finally {
            balanceRwLock.readLock().unlock();
        }
    }

    public List<String> applySettlementBatch(String batchId, List<TransferInstruction> instructions) {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId required");
        }
        if (instructions == null) {
            throw new IllegalArgumentException("instructions required");
        }

        List<String> existing = committedBatches.get(batchId);
        if (existing != null) {
            return existing;
        }

        BatchLock batchLock = acquireBatchLock(batchId);
        try {
            existing = committedBatches.get(batchId);
            if (existing != null) {
                return existing;
            }

            List<TransferInstruction> ops = new ArrayList<>(instructions);
            if (ops.isEmpty()) {
                List<String> empty = List.of();
                committedBatches.put(batchId, empty);
                return empty;
            }

            TreeSet<String> sortedAccountIds = new TreeSet<>();
            for (TransferInstruction ins : ops) {
                if (ins == null) {
                    throw new IllegalArgumentException("instruction must not be null");
                }
                validateTransferArgs(ins.fromAccountId(), ins.toAccountId(), ins.amountCents());
                sortedAccountIds.add(ins.fromAccountId());
                sortedAccountIds.add(ins.toAccountId());
            }

            balanceRwLock.readLock().lock();
            try {
                List<Account> lockedAccounts = new ArrayList<>(sortedAccountIds.size());
                try {
                    for (String id : sortedAccountIds) {
                        Account acc = accounts.get(id);
                        if (acc == null) {
                            throw new LedgerException("Account not found: " + id);
                        }
                        acc.lock.lock();
                        lockedAccounts.add(acc);
                    }

                    Map<String, Long> workingBalances = new HashMap<>(lockedAccounts.size() * 2);
                    for (Account acc : lockedAccounts) {
                        workingBalances.put(acc.id, acc.balanceCents);
                    }

                    // Validate entire batch atomically against working balances (supports chained transfers).
                    for (TransferInstruction ins : ops) {
                        long fromBal = workingBalances.get(ins.fromAccountId());
                        if (fromBal < ins.amountCents()) {
                            throw new LedgerException("Insufficient balance for account: " + ins.fromAccountId());
                        }
                        long toBal = workingBalances.get(ins.toAccountId());
                        long newToBal = addBalanceExact(toBal, ins.amountCents(), ins.toAccountId());
                        workingBalances.put(ins.fromAccountId(), fromBal - ins.amountCents());
                        workingBalances.put(ins.toAccountId(), newToBal);
                    }

                    // Commit phase: all validations succeeded, mutate balances and record entries.
                    for (Account acc : lockedAccounts) {
                        acc.balanceCents = workingBalances.get(acc.id);
                    }

                    long now = System.currentTimeMillis();
                    List<String> txIds = new ArrayList<>(ops.size());
                    for (TransferInstruction ins : ops) {
                        String txId = nextTxId();
                        String safeNote = ins.note() == null ? "" : ins.note();
                        recordTransferArtifacts(
                                txId,
                                ins.fromAccountId(),
                                ins.toAccountId(),
                                ins.amountCents(),
                                now,
                                safeNote
                        );
                        txIds.add(txId);
                    }

                    List<String> committed = List.copyOf(txIds);
                    committedBatches.put(batchId, committed);
                    return committed;
                } finally {
                    for (int i = lockedAccounts.size() - 1; i >= 0; i--) {
                        lockedAccounts.get(i).lock.unlock();
                    }
                }
            } finally {
                balanceRwLock.readLock().unlock();
            }
        } finally {
            releaseBatchLock(batchId, batchLock);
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
        if (limit < 1 || limit > 200) {
            throw new IllegalArgumentException("limit out of bounds");
        }
        EntryKey cursorKey = (cursor == null || cursor.isEmpty()) ? null : decodeCursor(cursor);

        if (accountId == null || fromEpochMs > toEpochMs) {
            return new PageResult(List.of(), null);
        }
        if (cursorKey != null && cursorKey.timestampMs() < fromEpochMs) {
            return new PageResult(List.of(), null);
        }

        AccountLedger ledger = ledgers.get(accountId);
        if (ledger == null) {
            return new PageResult(List.of(), null);
        }
        return ledger.query(fromEpochMs, toEpochMs, cursorKey, limit);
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

    private long addBalanceExact(long current, long delta, String accountId) {
        try {
            return Math.addExact(current, delta);
        } catch (ArithmeticException e) {
            throw new LedgerException("Balance overflow for account: " + accountId);
        }
    }

    private String nextTxId() {
        return String.format("tx-%012d", txSeq.incrementAndGet());
    }

    private void recordTransferArtifacts(
            String txId,
            String fromAccountId,
            String toAccountId,
            long amountCents,
            long timestampMs,
            String safeNote
    ) {
        byte[] payload = (txId + ":" + fromAccountId + "->" + toAccountId + ":" + amountCents)
                .getBytes(StandardCharsets.UTF_8);
        auditCache.put(txId, payload);
        appendEntry(new LedgerEntry(txId, fromAccountId, toAccountId, -amountCents, timestampMs, safeNote));
        appendEntry(new LedgerEntry(txId, toAccountId, fromAccountId, amountCents, timestampMs, safeNote));
    }

    private void appendEntry(LedgerEntry entry) {
        AccountLedger ledger = ledgers.computeIfAbsent(entry.accountId(), k -> new AccountLedger());
        ledger.add(entry);
    }

    private BatchLock acquireBatchLock(String batchId) {
        BatchLock entry = batchLocks.compute(batchId, (k, existing) -> {
            BatchLock b = existing != null ? existing : new BatchLock();
            b.waiters++;
            return b;
        });
        entry.lock.lock();
        return entry;
    }

    private void releaseBatchLock(String batchId, BatchLock entry) {
        entry.lock.unlock();
        batchLocks.computeIfPresent(batchId, (k, existing) -> {
            existing.waiters--;
            return existing.waiters == 0 ? null : existing;
        });
    }

    private static String encodeCursor(long timestampMs, String txId) {
        String raw = timestampMs + ":" + txId;
        return CURSOR_ENCODER.encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private static EntryKey decodeCursor(String cursor) {
        byte[] decodedBytes;
        try {
            decodedBytes = CURSOR_DECODER.decode(cursor);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid cursor format");
        }
        if (!CURSOR_ENCODER.encodeToString(decodedBytes).equals(cursor)) {
            throw new IllegalArgumentException("Invalid cursor format");
        }

        String raw;
        try {
            raw = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(decodedBytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("Invalid cursor format");
        }

        int sep = raw.indexOf(':');
        if (sep <= 0 || sep >= raw.length() - 1) {
            throw new IllegalArgumentException("Invalid cursor format");
        }
        String tsPart = raw.substring(0, sep);
        String txId = raw.substring(sep + 1);
        if (txId.isBlank() || txId.indexOf(':') >= 0) {
            throw new IllegalArgumentException("Invalid cursor format");
        }

        long timestampMs;
        try {
            timestampMs = Long.parseLong(tsPart);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid cursor format");
        }
        if (!Long.toString(timestampMs).equals(tsPart)) {
            throw new IllegalArgumentException("Invalid cursor format");
        }
        return new EntryKey(timestampMs, txId);
    }
}
