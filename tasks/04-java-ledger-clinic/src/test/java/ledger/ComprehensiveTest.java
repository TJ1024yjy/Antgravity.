package ledger;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class ComprehensiveTest {
    public static void main(String[] args) throws Exception {
        testTransferValidationAndEdgeCases();
        testDeadlockFreeHighContentionTransfers();
        testAtomicAndIdempotentBatches();
        testConcurrentBatchReplayAndMixedContention();
        testCursorPaginationCorrectnessAndConcurrentWrites();
        testQuerySla50kDistributedAndSingleAccount();
        testBoundedLruAuditCacheAndThreadLocalHygiene();
        testHttpServerConcurrencyMetricsAndLifecycle();
        System.out.println("COMPREHENSIVE_OK: all 8 test suites passed");
    }

    private static void testTransferValidationAndEdgeCases() {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("alice", 10_000);
        engine.createAccount("bob", 5_000);

        expectThrows(IllegalArgumentException.class, () -> engine.transfer(null, "bob", 100, "x"));
        expectThrows(IllegalArgumentException.class, () -> engine.transfer("alice", null, 100, "x"));
        expectThrows(IllegalArgumentException.class, () -> engine.transfer("alice", "alice", 100, "self"));
        expectThrows(IllegalArgumentException.class, () -> engine.transfer("alice", "bob", 0, "zero"));
        expectThrows(IllegalArgumentException.class, () -> engine.transfer("alice", "bob", -50, "neg"));
        expectThrows(IllegalArgumentException.class, () -> engine.transfer("alice", "bob", Long.MIN_VALUE, "min"));
        expectThrows(LedgerException.class, () -> engine.transfer("ghost", "bob", 100, "missing"));
        expectThrows(LedgerException.class, () -> engine.transfer("alice", "ghost", 100, "missing"));
        expectThrows(LedgerException.class, () -> engine.transfer("alice", "bob", 10_001, "overdraft"));

        assert engine.getBalance("alice") == 10_000 : "alice balance mutated on failed transfer";
        assert engine.getBalance("bob") == 5_000 : "bob balance mutated on failed transfer";
        assert engine.getTotalSystemBalance() == 15_000 : "system balance changed";
        assert engine.queryLedger("alice", 0, Long.MAX_VALUE, null, 10).items().isEmpty()
                : "failed transfers should not emit ledger entries";

        // Null note should succeed cleanly
        String tx = engine.transfer("alice", "bob", 1_000, null);
        assert tx != null && !tx.isBlank();
        assert engine.getBalance("alice") == 9_000;
        assert engine.getBalance("bob") == 6_000;
        assert engine.getAuditPayload(tx) != null;
        System.out.println("[PASS] testTransferValidationAndEdgeCases");
    }

    private static void testDeadlockFreeHighContentionTransfers() throws Exception {
        LedgerEngine engine = new LedgerEngine(256);
        String[] ids = {"A", "B", "C", "D"};
        long initialPerAccount = 1_000_000L;
        for (String id : ids) {
            engine.createAccount(id, initialPerAccount);
        }
        long expectedTotal = initialPerAccount * ids.length;

        int workerThreads = 32;
        int opsPerThread = 600;
        ExecutorService pool = Executors.newFixedThreadPool(workerThreads + 1);
        CountDownLatch startLatch = new CountDownLatch(1);
        AtomicBoolean done = new AtomicBoolean(false);
        AtomicReference<Throwable> verifierFailure = new AtomicReference<>();
        AtomicInteger successfulTransfers = new AtomicInteger(0);
        AtomicInteger totalSnapshotsChecked = new AtomicInteger(0);

        // Continuous invariant checker running concurrently with bidirectional & ring contention
        Future<?> verifier = pool.submit(() -> {
            try {
                startLatch.await();
                while (!done.get()) {
                    long total = engine.getTotalSystemBalance();
                    if (total != expectedTotal) {
                        verifierFailure.compareAndSet(null,
                                new AssertionError("Conservation violated mid-flight: " + total + " != " + expectedTotal));
                        break;
                    }
                    for (String id : ids) {
                        long bal = engine.getBalance(id);
                        if (bal < 0) {
                            verifierFailure.compareAndSet(null,
                                    new AssertionError("Negative balance for " + id + ": " + bal));
                            break;
                        }
                    }
                    totalSnapshotsChecked.incrementAndGet();
                }
            } catch (Throwable t) {
                verifierFailure.compareAndSet(null, t);
            }
        });

        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < workerThreads; t++) {
            final int tid = t;
            futures.add(pool.submit(() -> {
                try {
                    startLatch.await();
                    Random rng = new Random(1000L + tid);
                    for (int i = 0; i < opsPerThread; i++) {
                        String from;
                        String to;
                        if (tid < 16) {
                            // Heavy AB-BA bidirectional contention
                            if ((tid + i) % 2 == 0) {
                                from = "A";
                                to = "B";
                            } else {
                                from = "B";
                                to = "A";
                            }
                        } else if (tid < 24) {
                            // Ring contention A -> B -> C -> A
                            int idx = (tid + i) % 3;
                            from = ids[idx];
                            to = ids[(idx + 1) % 3];
                        } else {
                            // Random pairs across all 4 accounts
                            int a = rng.nextInt(ids.length);
                            int b = rng.nextInt(ids.length - 1);
                            if (b >= a) {
                                b++;
                            }
                            from = ids[a];
                            to = ids[b];
                        }
                        long amount = 1 + rng.nextInt(500);
                        try {
                            engine.transfer(from, to, amount, "t" + tid);
                            successfulTransfers.incrementAndGet();
                        } catch (LedgerException ignored) {
                            // Insufficient balance is legal under random drain
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }));
        }

        long t0 = System.nanoTime();
        startLatch.countDown();
        for (Future<?> f : futures) {
            f.get(15, TimeUnit.SECONDS);
        }
        done.set(true);
        verifier.get(5, TimeUnit.SECONDS);
        pool.shutdownNow();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

        if (verifierFailure.get() != null) {
            throw new AssertionError("Concurrent invariant failure", verifierFailure.get());
        }
        assert engine.getTotalSystemBalance() == expectedTotal
                : "Final total mismatch: " + engine.getTotalSystemBalance();
        assert successfulTransfers.get() == workerThreads * opsPerThread
                : "Expected all transfers to succeed with ample balances, got " + successfulTransfers.get();

        // Reconcile full ledger sums against account balances
        int totalEntriesCount = 0;
        for (String id : ids) {
            long deltaSum = 0;
            String cursor = null;
            do {
                PageResult page = engine.queryLedger(id, 0, Long.MAX_VALUE, cursor, 200);
                for (LedgerEntry e : page.items()) {
                    deltaSum += e.deltaCents();
                    totalEntriesCount++;
                }
                cursor = page.nextCursor();
            } while (cursor != null);
            assert initialPerAccount + deltaSum == engine.getBalance(id)
                    : "Ledger reconciliation mismatch for " + id;
        }
        assert totalEntriesCount == successfulTransfers.get() * 2
                : "Expected 2 entries per transfer: " + totalEntriesCount;

        // Low-balance 100-thread bidirectional contention where many transfers fail with insufficient funds
        LedgerEngine tight = new LedgerEngine(64);
        tight.createAccount("p1", 50);
        tight.createAccount("p2", 50);
        ExecutorService burstPool = Executors.newFixedThreadPool(100);
        CyclicBarrier burstBarrier = new CyclicBarrier(100);
        List<Future<?>> burstFutures = new ArrayList<>();
        for (int t = 0; t < 100; t++) {
            final boolean dir = (t % 2 == 0);
            burstFutures.add(burstPool.submit(() -> {
                try {
                    burstBarrier.await(5, TimeUnit.SECONDS);
                    for (int k = 0; k < 50; k++) {
                        try {
                            tight.transfer(dir ? "p1" : "p2", dir ? "p2" : "p1", 30, "tight");
                        } catch (LedgerException ignored) {
                            // Expected when balance < 30
                        }
                        assert tight.getBalance("p1") >= 0 && tight.getBalance("p2") >= 0;
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }));
        }
        for (Future<?> f : burstFutures) {
            f.get(15, TimeUnit.SECONDS);
        }
        burstPool.shutdownNow();
        assert tight.getTotalSystemBalance() == 100 : "Low-balance conservation violated";

        System.out.println("[PASS] testDeadlockFreeHighContentionTransfers ("
                + successfulTransfers.get() + " transfers, "
                + totalSnapshotsChecked.get() + " live snapshots in " + elapsedMs + " ms)");
    }

    private static void testAtomicAndIdempotentBatches() {
        LedgerEngine engine = new LedgerEngine(128);
        engine.createAccount("A", 500);
        engine.createAccount("B", 0);
        engine.createAccount("C", 0);
        engine.createAccount("D", 100);

        expectThrows(IllegalArgumentException.class, () -> engine.applySettlementBatch(null, List.of()));
        expectThrows(IllegalArgumentException.class, () -> engine.applySettlementBatch("   ", List.of()));
        expectThrows(IllegalArgumentException.class, () -> engine.applySettlementBatch("b0", null));

        // Failure on step 4 (insufficient balance) must roll back steps 1..3 completely and NOT poison batchId
        List<TransferInstruction> failingBatch = List.of(
                new TransferInstruction("A", "B", 200, "s1"),
                new TransferInstruction("B", "C", 200, "s2"),
                new TransferInstruction("C", "D", 150, "s3"),
                new TransferInstruction("D", "A", 999, "s4-fails")
        );
        expectThrows(LedgerException.class, () -> engine.applySettlementBatch("batch-retryable", failingBatch));

        assert engine.getBalance("A") == 500 : "A changed after rollback";
        assert engine.getBalance("B") == 0 : "B changed after rollback";
        assert engine.getBalance("C") == 0 : "C changed after rollback";
        assert engine.getBalance("D") == 100 : "D changed after rollback";
        for (String acc : List.of("A", "B", "C", "D")) {
            assert engine.queryLedger(acc, 0, Long.MAX_VALUE, null, 50).items().isEmpty()
                    : "Rolled back batch leaked ledger entry for " + acc;
        }

        // Failure due to self-transfer / missing account / invalid amount in later step
        expectThrows(IllegalArgumentException.class, () -> engine.applySettlementBatch("batch-bad-self", List.of(
                new TransferInstruction("A", "B", 100, "ok"),
                new TransferInstruction("B", "B", 50, "self")
        )));
        expectThrows(IllegalArgumentException.class, () -> engine.applySettlementBatch("batch-bad-amt", List.of(
                new TransferInstruction("A", "B", 100, "ok"),
                new TransferInstruction("B", "C", 0, "zero")
        )));
        expectThrows(LedgerException.class, () -> engine.applySettlementBatch("batch-bad-acc", List.of(
                new TransferInstruction("A", "B", 100, "ok"),
                new TransferInstruction("B", "NO_SUCH", 50, "missing")
        )));
        assert engine.getBalance("A") == 500 && engine.getBalance("B") == 0;

        // Top up D so "batch-retryable" can now succeed with the EXACT same batchId!
        engine.createAccount("FUNDER", 1_000);
        engine.transfer("FUNDER", "D", 900, "topup"); // D now has 1000

        List<String> firstTxIds = engine.applySettlementBatch("batch-retryable", failingBatch);
        assert firstTxIds.size() == 4;
        // Balances after batch:
        // A: 500 - 200 + 999 = 1299
        // B: 0 + 200 - 200 = 0
        // C: 0 + 200 - 150 = 50
        // D: 1000 + 150 - 999 = 151
        assert engine.getBalance("A") == 1_299 : "A=" + engine.getBalance("A");
        assert engine.getBalance("B") == 0 : "B=" + engine.getBalance("B");
        assert engine.getBalance("C") == 50 : "C=" + engine.getBalance("C");
        assert engine.getBalance("D") == 151 : "D=" + engine.getBalance("D");
        assert engine.getTotalSystemBalance() == 1_600;

        // Sequential idempotent replay must return the EXACT same txIds without re-executing
        List<String> replayedTxIds = engine.applySettlementBatch("batch-retryable", failingBatch);
        assert replayedTxIds.equals(firstTxIds) : "Idempotent replay returned different txIds";
        assert engine.getBalance("A") == 1_299;
        assert engine.getBalance("D") == 151;
        assert engine.queryLedger("C", 0, Long.MAX_VALUE, null, 50).items().size() == 2
                : "Replay wrote duplicate ledger entries";

        // Sequential chained transfer where B starts at 0 and forwards full amount to C
        List<String> chainIds = engine.applySettlementBatch("batch-chain", List.of(
                new TransferInstruction("A", "B", 300, "hop1"),
                new TransferInstruction("B", "C", 300, "hop2")
        ));
        assert chainIds.size() == 2;
        assert engine.getBalance("A") == 999;
        assert engine.getBalance("B") == 0;
        assert engine.getBalance("C") == 350;

        System.out.println("[PASS] testAtomicAndIdempotentBatches");
    }

    private static void testConcurrentBatchReplayAndMixedContention() throws Exception {
        LedgerEngine engine = new LedgerEngine(512);
        engine.createAccount("X", 100_000);
        engine.createAccount("Y", 100_000);
        engine.createAccount("Z", 100_000);
        long expectedTotal = 300_000L;

        // Part 1: 32 threads concurrently submitting the EXACT same batchId
        int threads = 32;
        CyclicBarrier barrier = new CyclicBarrier(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<TransferInstruction> batch = List.of(
                new TransferInstruction("X", "Y", 1_000, "c1"),
                new TransferInstruction("Y", "Z", 500, "c2")
        );

        List<Future<List<String>>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return engine.applySettlementBatch("concurrent-idempotent-1", batch);
            }));
        }

        List<String> canonical = futures.get(0).get(10, TimeUnit.SECONDS);
        assert canonical.size() == 2;
        for (Future<List<String>> f : futures) {
            List<String> res = f.get(10, TimeUnit.SECONDS);
            assert res.equals(canonical) : "Concurrent replay diverged: " + res + " vs " + canonical;
        }
        assert engine.getBalance("X") == 99_000 : "Concurrent replay debited X more than once";
        assert engine.getBalance("Y") == 100_500;
        assert engine.getBalance("Z") == 100_500;
        assert engine.queryLedger("X", 0, Long.MAX_VALUE, null, 50).items().size() == 1;

        // Part 2: Mixed concurrent transfers + distinct batches + balance invariant verifier
        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicReference<Throwable> err = new AtomicReference<>();
        Future<?> watcher = pool.submit(() -> {
            while (!stop.get()) {
                long sum = engine.getTotalSystemBalance();
                if (sum != expectedTotal) {
                    err.compareAndSet(null, new AssertionError("Total drifted during mixed batches: " + sum));
                    break;
                }
            }
        });

        List<Future<?>> mixedFutures = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            final int id = i;
            mixedFutures.add(pool.submit(() -> {
                for (int k = 0; k < 50; k++) {
                    if (id % 2 == 0) {
                        engine.applySettlementBatch("mix-" + id + "-" + k, List.of(
                                new TransferInstruction("Z", "X", 10, "b1"),
                                new TransferInstruction("X", "Y", 10, "b2"),
                                new TransferInstruction("Y", "Z", 10, "b3")
                        ));
                    } else {
                        engine.transfer("Y", "X", 5, "t1");
                        engine.transfer("X", "Y", 5, "t2");
                    }
                }
            }));
        }
        for (Future<?> f : mixedFutures) {
            f.get(15, TimeUnit.SECONDS);
        }
        stop.set(true);
        watcher.get(5, TimeUnit.SECONDS);
        pool.shutdownNow();

        if (err.get() != null) {
            throw new AssertionError("Mixed contention invariant failed", err.get());
        }
        assert engine.getTotalSystemBalance() == expectedTotal;
        System.out.println("[PASS] testConcurrentBatchReplayAndMixedContention");
    }

    private static void testCursorPaginationCorrectnessAndConcurrentWrites() {
        LedgerEngine engine = new LedgerEngine(64);

        // Limit bounds & invalid cursor validation
        expectThrows(IllegalArgumentException.class, () -> engine.queryLedger("a", 0, 100, null, 0));
        expectThrows(IllegalArgumentException.class, () -> engine.queryLedger("a", 0, 100, null, -1));
        expectThrows(IllegalArgumentException.class, () -> engine.queryLedger("a", 0, 100, null, 201));
        expectThrows(IllegalArgumentException.class, () -> engine.queryLedger(null, 0, 100, null, 10));
        for (String badCursor : List.of("0", "10", "invalid", "   ", "==", "AAAA", "v1:100:tx-1", "!!!")) {
            expectThrows(IllegalArgumentException.class,
                    () -> engine.queryLedger("a", 0, Long.MAX_VALUE, badCursor, 10));
        }

        // Seed 25 entries for acct-1 with deliberate timestamp ties and out-of-order inserts
        List<String> expectedOrder = new ArrayList<>();
        Map<String, Long> tsByTx = new HashMap<>();
        long[] timestamps = {
                1000, 1000, 1000, 1005, 1002,
                1002, 1010, 1010, 1010, 1010,
                1001, 1003, 1004, 1006, 1007,
                1008, 1009, 1009, 1011, 1012,
                1012, 1013, 1014, 1015, 1015
        };
        for (int i = 0; i < timestamps.length; i++) {
            String tx = engine.recordEntryForTesting("acct-1", "cp", i + 1L, timestamps[i], "n" + i);
            expectedOrder.add(tx);
            tsByTx.put(tx, timestamps[i]);
        }
        // Noise entries outside range and for other accounts
        engine.recordEntryForTesting("acct-1", "cp", 99, 999, "below");
        engine.recordEntryForTesting("acct-1", "cp", 99, 1016, "above");
        engine.recordEntryForTesting("acct-2", "cp", 99, 1005, "other-account");

        expectedOrder.sort((a, b) -> {
            int cmp = Long.compare(tsByTx.get(b), tsByTx.get(a));
            return cmp != 0 ? cmp : b.compareTo(a);
        });

        // Paginate with limit=4 while concurrently inserting newer entries between EVERY page!
        List<LedgerEntry> collected = new ArrayList<>();
        Set<String> seenTx = new HashSet<>();
        String cursor = null;
        int pageNum = 0;
        do {
            PageResult page = engine.queryLedger("acct-1", 1000, 1015, cursor, 4);
            for (LedgerEntry e : page.items()) {
                assert e.accountId().equals("acct-1");
                assert e.timestampMs() >= 1000 && e.timestampMs() <= 1015;
                assert seenTx.add(e.txId()) : "Duplicate txId during cursor pagination: " + e.txId();
                collected.add(e);
            }
            cursor = page.nextCursor();
            pageNum++;

            // Inject newer timestamp entries (in-range high ts & out-of-range higher ts) AND same-ts newer txId
            if (cursor != null) {
                engine.recordEntryForTesting("acct-1", "cp", 777, 2000 + pageNum, "new-future");
                LedgerEntry last = page.items().get(page.items().size() - 1);
                // Same timestamp as last item, strictly greater txId -> sorts BEFORE cursor, must NOT reappear!
                engine.recordEntryForTesting("acct-1", "cp", 888, last.timestampMs(), "same-ts-newer-tx");
                // Higher timestamp inside [1000, 1015] if possible
                if (last.timestampMs() < 1015) {
                    engine.recordEntryForTesting("acct-1", "cp", 999, 1015, "in-range-newer");
                }
            }
        } while (cursor != null);

        List<String> actualOrder = collected.stream().map(LedgerEntry::txId).toList();
        assert actualOrder.equals(expectedOrder)
                : "Pagination mismatch! expected=" + expectedOrder.size() + ", actual=" + actualOrder.size();

        // Exact boundary test: 5 entries, limit=5 -> nextCursor MUST be null
        for (int i = 0; i < 5; i++) {
            engine.recordEntryForTesting("exact-acc", "cp", 10, 5000 + i, "e");
        }
        PageResult exactPage = engine.queryLedger("exact-acc", 5000, 5004, null, 5);
        assert exactPage.items().size() == 5;
        assert exactPage.nextCursor() == null : "Expected null nextCursor when exact limit reached";

        // Inverted range returns empty
        PageResult empty = engine.queryLedger("exact-acc", 6000, 5000, null, 10);
        assert empty.items().isEmpty() && empty.nextCursor() == null;

        // Extreme timestamp bounds: Long.MIN_VALUE, -100, 0, Long.MAX_VALUE
        String txMin = engine.recordEntryForTesting("bounds-acc", "cp", 1, Long.MIN_VALUE, "min");
        String txNeg = engine.recordEntryForTesting("bounds-acc", "cp", 2, -100L, "neg");
        String txZero = engine.recordEntryForTesting("bounds-acc", "cp", 3, 0L, "zero");
        String txMax = engine.recordEntryForTesting("bounds-acc", "cp", 4, Long.MAX_VALUE, "max");
        List<String> boundCollected = new ArrayList<>();
        String bCur = null;
        do {
            PageResult bp = engine.queryLedger("bounds-acc", Long.MIN_VALUE, Long.MAX_VALUE, bCur, 2);
            for (LedgerEntry e : bp.items()) {
                boundCollected.add(e.txId());
            }
            bCur = bp.nextCursor();
        } while (bCur != null);
        assert boundCollected.equals(List.of(txMax, txZero, txNeg, txMin))
                : "Extreme timestamp pagination failed: " + boundCollected;

        PageResult minOnly = engine.queryLedger("bounds-acc", Long.MIN_VALUE, Long.MIN_VALUE, null, 10);
        assert minOnly.items().size() == 1 && minOnly.items().get(0).txId().equals(txMin);
        PageResult maxOnly = engine.queryLedger("bounds-acc", Long.MAX_VALUE, Long.MAX_VALUE, null, 10);
        assert maxOnly.items().size() == 1 && maxOnly.items().get(0).txId().equals(txMax);

        System.out.println("[PASS] testCursorPaginationCorrectnessAndConcurrentWrites");
    }

    private static void testQuerySla50kDistributedAndSingleAccount() {
        // Test A: 50,000 entries distributed across 100 accounts
        LedgerEngine engine = new LedgerEngine(64);
        Random rng = new Random(42L);
        int totalEntries = 50_000;
        int numAccounts = 100;
        long baseTs = 1_700_000_000_000L;

        for (int i = 0; i < totalEntries; i++) {
            String acc = "acc-" + (i % numAccounts);
            long ts = baseTs + rng.nextInt(1_000_000);
            engine.recordEntryForTesting(acc, "cp", (i % 2 == 0 ? 100 : -100), ts, "hist");
        }

        // Measure 200 random-account time-range paginated queries (cold, immediately after load)
        long startNs = System.nanoTime();
        long totalReturned = 0;
        for (int q = 0; q < 200; q++) {
            String acc = "acc-" + rng.nextInt(numAccounts);
            long from = baseTs + rng.nextInt(500_000);
            long to = from + 100_000 + rng.nextInt(300_000);
            PageResult p1 = engine.queryLedger(acc, from, to, null, 20);
            totalReturned += p1.items().size();
            verifyDescendingOrder(p1.items(), acc, from, to);
            if (p1.nextCursor() != null) {
                PageResult p2 = engine.queryLedger(acc, from, to, p1.nextCursor(), 20);
                totalReturned += p2.items().size();
                verifyDescendingOrder(p2.items(), acc, from, to);
            }
        }
        long distributedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        assert totalReturned > 0;
        assert distributedMs < 250 : "Distributed 50k SLA exceeded: " + distributedMs + " ms (limit 250 ms)";

        // Test B: 50,000 entries concentrated in a SINGLE hot account
        LedgerEngine hotEngine = new LedgerEngine(64);
        for (int i = 0; i < totalEntries; i++) {
            long ts = baseTs + rng.nextInt(1_000_000);
            hotEngine.recordEntryForTesting("whale", "cp", 10, ts, "hot");
        }
        long hotStartNs = System.nanoTime();
        long hotReturned = 0;
        for (int q = 0; q < 200; q++) {
            long from = baseTs + rng.nextInt(700_000);
            long to = from + 50_000;
            PageResult p1 = hotEngine.queryLedger("whale", from, to, null, 25);
            hotReturned += p1.items().size();
            verifyDescendingOrder(p1.items(), "whale", from, to);
            if (p1.nextCursor() != null) {
                PageResult p2 = hotEngine.queryLedger("whale", from, to, p1.nextCursor(), 25);
                hotReturned += p2.items().size();
                verifyDescendingOrder(p2.items(), "whale", from, to);
            }
        }
        long hotMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - hotStartNs);
        assert hotReturned > 0;
        assert hotMs < 250 : "Single-account 50k SLA exceeded: " + hotMs + " ms (limit 250 ms)";

        System.out.println("[PASS] testQuerySla50kDistributedAndSingleAccount (distributed 200 queries: "
                + distributedMs + " ms, single-account 200 queries: " + hotMs + " ms, SLA < 250 ms)");
    }

    private static void verifyDescendingOrder(List<LedgerEntry> items, String acc, long from, long to) {
        for (int i = 0; i < items.size(); i++) {
            LedgerEntry e = items.get(i);
            assert e.accountId().equals(acc);
            assert e.timestampMs() >= from && e.timestampMs() <= to;
            if (i > 0) {
                LedgerEntry prev = items.get(i - 1);
                boolean ok = prev.timestampMs() > e.timestampMs()
                        || (prev.timestampMs() == e.timestampMs() && prev.txId().compareTo(e.txId()) > 0);
                assert ok : "Ordering violated between " + prev + " and " + e;
            }
        }
    }

    private static void testBoundedLruAuditCacheAndThreadLocalHygiene() throws Exception {
        expectThrows(IllegalArgumentException.class, () -> new AuditCache(0));
        expectThrows(IllegalArgumentException.class, () -> new AuditCache(-3));

        // Capacity-1 boundary check
        AuditCache tiny = new AuditCache(1);
        tiny.put("only1", new byte[]{1});
        assert tiny.size() == 1 && tiny.get("only1") != null;
        tiny.put("only2", new byte[]{2});
        assert tiny.size() == 1 && tiny.get("only1") == null && tiny.get("only2") != null;

        // Exact LRU eviction semantics
        AuditCache cache = new AuditCache(3);
        assert cache.getMaxEntries() == 3;
        cache.put("k1", "v1".getBytes(StandardCharsets.UTF_8));
        cache.put("k2", "v2".getBytes(StandardCharsets.UTF_8));
        cache.put("k3", "v3".getBytes(StandardCharsets.UTF_8));
        assert cache.size() == 3;

        // Access k1 -> LRU order becomes [k2, k3, k1]
        byte[] v1 = cache.get("k1");
        assert Arrays.equals(v1, "v1".getBytes(StandardCharsets.UTF_8));
        // Defensive copy check
        v1[0] = 'X';
        assert Arrays.equals(cache.get("k1"), "v1".getBytes(StandardCharsets.UTF_8))
                : "Cache returned non-defensive internal array";

        // Insert k4 -> k2 (least recently used) MUST be evicted
        cache.put("k4", "v4".getBytes(StandardCharsets.UTF_8));
        assert cache.size() == 3;
        assert cache.get("k2") == null : "Expected k2 to be evicted";
        assert cache.get("k1") != null : "k1 should remain after recent access";
        assert cache.get("k3") != null;
        assert cache.get("k4") != null;

        // Concurrent boundedness check on AuditCache and LedgerEngine
        LedgerEngine engine = new LedgerEngine(32);
        engine.createAccount("c1", 10_000_000);
        engine.createAccount("c2", 10_000_000);
        ExecutorService pool = Executors.newFixedThreadPool(16);
        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < 16; t++) {
            final int tid = t;
            futures.add(pool.submit(() -> {
                for (int i = 0; i < 200; i++) {
                    String tx = engine.transfer("c1", "c2", 1, "m");
                    assert engine.getAuditCacheSize() <= 32
                            : "AuditCache exceeded bound: " + engine.getAuditCacheSize();
                    if (i % 10 == 0) {
                        engine.getAuditPayload(tx);
                    }
                    cache.put("t" + tid + "-" + i, new byte[]{1, 2, 3});
                    assert cache.size() <= 3 : "Cache exceeded maxEntries=3: " + cache.size();
                }
            }));
        }
        for (Future<?> f : futures) {
            f.get(15, TimeUnit.SECONDS);
        }
        pool.shutdownNow();
        assert engine.getAuditCacheSize() == 32;

        // ThreadLocal hygiene: normal return, exception, nested contexts, and fixed-thread-pool reuse
        assert AuditCache.currentRequestId() == null;
        String res = AuditCache.withRequestContext("req-outer", () -> {
            assert "req-outer".equals(AuditCache.currentRequestId());
            String inner = AuditCache.withRequestContext("req-inner", () -> {
                assert "req-inner".equals(AuditCache.currentRequestId());
                return "ok";
            });
            assert "ok".equals(inner);
            assert "req-outer".equals(AuditCache.currentRequestId()) : "Outer context not restored";

            // Nested throwing call must still restore outer context
            try {
                AuditCache.withRequestContext("req-boom", () -> {
                    assert "req-boom".equals(AuditCache.currentRequestId());
                    throw new IllegalStateException("boom");
                });
                assert false : "Expected boom";
            } catch (IllegalStateException expected) {
                assert "req-outer".equals(AuditCache.currentRequestId()) : "Outer context lost on exception";
            }
            return "done";
        });
        assert "done".equals(res);
        assert AuditCache.currentRequestId() == null : "ThreadLocal leaked after normal exit";

        // Top-level throwing call must still clear ThreadLocal
        expectThrows(RuntimeException.class, () -> AuditCache.withRequestContext("req-top-fail", () -> {
            assert "req-top-fail".equals(AuditCache.currentRequestId());
            throw new RuntimeException("fail");
        }));
        assert AuditCache.currentRequestId() == null : "ThreadLocal leaked after exception";

        // Pooled worker reuse check (2 threads, 200 sequential/concurrent tasks)
        ExecutorService reusePool = Executors.newFixedThreadPool(2);
        List<Future<?>> reuseFutures = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            final int idx = i;
            reuseFutures.add(reusePool.submit(() -> {
                assert AuditCache.currentRequestId() == null
                        : "ThreadLocal bled from previous pooled task: " + AuditCache.currentRequestId();
                if (idx % 3 == 0) {
                    try {
                        AuditCache.withRequestContext("pooled-err-" + idx, () -> {
                            assert ("pooled-err-" + idx).equals(AuditCache.currentRequestId());
                            throw new RuntimeException("simulated error");
                        });
                    } catch (RuntimeException ignored) {
                    }
                } else if (idx % 3 == 1) {
                    AuditCache.withRequestContext("pooled-ok-" + idx, () -> {
                        assert ("pooled-ok-" + idx).equals(AuditCache.currentRequestId());
                        return null;
                    });
                }
                assert AuditCache.currentRequestId() == null
                        : "ThreadLocal not cleaned on worker thread after task " + idx;
            }));
        }
        for (Future<?> f : reuseFutures) {
            f.get(10, TimeUnit.SECONDS);
        }
        reusePool.shutdownNow();

        System.out.println("[PASS] testBoundedLruAuditCacheAndThreadLocalHygiene");
    }

    private static void testHttpServerConcurrencyMetricsAndLifecycle() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("u1", 4_200);
        engine.createAccount("user+1", 7_700);

        int maxThreads = 4;
        int boundPort;
        LedgerHttpServer srv = new LedgerHttpServer(engine, 0, maxThreads);
        try {
            assert srv.getActiveThreadsBound() == maxThreads : "Wrong active threads bound";
            boundPort = srv.start();
            assert boundPort > 0;

            HttpClient client = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .build();

            // Basic endpoints check
            HttpResponse<String> rAcc = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + boundPort + "/accounts/user+1")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assert rAcc.statusCode() == 200 && rAcc.body().contains("7700")
                    : "Expected 200 for user+1, got " + rAcc.statusCode() + " " + rAcc.body();

            HttpResponse<String> r404 = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + boundPort + "/accounts/missing")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assert r404.statusCode() == 404 : "Expected 404, got " + r404.statusCode();

            // High-concurrency /health burst -> exact atomic request count delta + bounded worker threads
            long before = srv.getTotalRequests();
            int totalHealthRequests = 200;
            ExecutorService clientPool = Executors.newFixedThreadPool(16);
            List<Callable<Integer>> tasks = new ArrayList<>();
            for (int i = 0; i < totalHealthRequests; i++) {
                final int idx = i;
                tasks.add(() -> {
                    HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + boundPort + "/health"))
                            .header("X-Request-Id", "http-req-" + idx)
                            .GET()
                            .build();
                    HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
                    assert resp.statusCode() == 200 && resp.body().contains("\"status\":\"ok\"")
                            : "Unexpected health response: " + resp.statusCode() + " " + resp.body();
                    return resp.statusCode();
                });
            }
            List<Future<Integer>> results = clientPool.invokeAll(tasks);
            for (Future<Integer> f : results) {
                assert f.get(15, TimeUnit.SECONDS) == 200;
            }
            clientPool.shutdownNow();

            long after = srv.getTotalRequests();
            assert after - before == totalHealthRequests
                    : "Expected exact delta " + totalHealthRequests + ", got " + (after - before);

            // Verify live worker threads never exceed maxThreads
            long workerCount = countHttpWorkerThreads();
            assert workerCount <= maxThreads
                    : "HTTP worker threads exceeded bound: " + workerCount + " > " + maxThreads;

            // Verify /metrics JSON reflects exact totalRequests
            HttpResponse<String> rMetrics = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + boundPort + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assert rMetrics.statusCode() == 200;
            long expectedMetricsCount = srv.getTotalRequests();
            assert rMetrics.body().contains("\"totalRequests\":" + expectedMetricsCount)
                    : "Metrics body mismatch: " + rMetrics.body() + " expected " + expectedMetricsCount;
        } finally {
            srv.close();
        }

        // Idempotent second close
        srv.close();

        // Wait briefly if needed and verify zero lingering ledger-http-worker threads
        long remainingWorkers = countHttpWorkerThreads();
        assert remainingWorkers == 0 : "HTTP worker threads leaked after close(): " + remainingWorkers;

        // Verify port was actually released and can be rebound
        try (ServerSocket rebind = new ServerSocket()) {
            rebind.setReuseAddress(true);
            rebind.bind(new InetSocketAddress("127.0.0.1", boundPort));
        }

        // Single-worker bound test: maxThreads=1 still serves 50 concurrent requests cleanly
        try (LedgerHttpServer singleSrv = new LedgerHttpServer(engine, 0, 1)) {
            assert singleSrv.getActiveThreadsBound() == 1;
            int p = singleSrv.start();
            HttpClient c = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            ExecutorService cp = Executors.newFixedThreadPool(10);
            List<Callable<Integer>> reqs = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                reqs.add(() -> c.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + p + "/health")).GET().build(),
                        HttpResponse.BodyHandlers.ofString()).statusCode());
            }
            for (Future<Integer> f : cp.invokeAll(reqs)) {
                assert f.get(10, TimeUnit.SECONDS) == 200;
            }
            cp.shutdownNow();
            assert singleSrv.getTotalRequests() == 50;
            assert countHttpWorkerThreads() <= 1;
        }
        assert countHttpWorkerThreads() == 0;

        System.out.println("[PASS] testHttpServerConcurrencyMetricsAndLifecycle (200 concurrent reqs, exact atomic count, clean close)");
    }

    private static long countHttpWorkerThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.isAlive() && t.getName().startsWith("ledger-http-worker-"))
                .count();
    }

    private static void expectThrows(Class<? extends Throwable> expectedType, Runnable action) {
        try {
            action.run();
        } catch (Throwable t) {
            if (expectedType.isInstance(t)) {
                return;
            }
            throw new AssertionError("Expected " + expectedType.getSimpleName()
                    + " but got " + t.getClass().getSimpleName() + ": " + t.getMessage(), t);
        }
        throw new AssertionError("Expected " + expectedType.getSimpleName() + " but nothing was thrown");
    }
}
