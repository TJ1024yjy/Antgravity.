package ledger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ComprehensiveTest {
    public static void main(String[] args) throws Exception {
        SmokeTest.main(args);
        testDeadlockFreeConcurrentTransfersAndConservation();
        testAtomicIdempotentBatches();
        testIndexedCursorQueryPerformanceAndStability();
        testBoundedLruCacheAndThreadLocalHygiene();
        testHttpConcurrencyMetricsBoundsAndLifecycle();
        System.out.println("COMPREHENSIVE_OK: all Task 04 tests & SLAs passed!");
    }

    private static void testDeadlockFreeConcurrentTransfersAndConservation() throws Exception {
        LedgerEngine engine = new LedgerEngine(128);
        int numAccounts = 6;
        long initBal = 100_000L;
        for (int i = 0; i < numAccounts; i++) {
            engine.createAccount("acc-" + i, initBal);
        }
        long expectedTotal = numAccounts * initBal;

        // Self-transfer & validation checks
        expectThrows(IllegalArgumentException.class, () -> engine.transfer("acc-0", "acc-0", 10, "self"));
        expectThrows(IllegalArgumentException.class, () -> engine.transfer("acc-0", "acc-1", 0, "zero"));
        expectThrows(IllegalArgumentException.class, () -> engine.transfer("acc-0", "acc-1", -5, "neg"));
        expectThrows(LedgerException.class, () -> engine.transfer("acc-0", "missing", 10, "noacc"));

        int threads = 16;
        int opsPerThread = 500;
        ExecutorService pool = Executors.newFixedThreadPool(threads + 2);
        AtomicBoolean running = new AtomicBoolean(true);

        // Concurrent invariant checker ensuring getTotalSystemBalance() NEVER observes torn total
        Future<?> auditor = pool.submit(() -> {
            while (running.get()) {
                long total = engine.getTotalSystemBalance();
                assert total == expectedTotal : "Torn or non-conserved total: " + total + " != " + expectedTotal;
            }
        });

        List<Future<?>> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final int seed = t;
            workers.add(pool.submit(() -> {
                Random rnd = new Random(1000 + seed);
                for (int i = 0; i < opsPerThread; i++) {
                    int a = rnd.nextInt(numAccounts);
                    int b = rnd.nextInt(numAccounts - 1);
                    if (b >= a) b++;
                    try {
                        engine.transfer("acc-" + a, "acc-" + b, 1 + rnd.nextInt(500), "t");
                    } catch (LedgerException ignored) {
                        // Insufficient balance is valid under contention
                    }
                }
            }));
        }

        for (Future<?> f : workers) {
            f.get(10, TimeUnit.SECONDS);
        }
        running.set(false);
        auditor.get(5, TimeUnit.SECONDS);
        pool.shutdownNow();

        assert engine.getTotalSystemBalance() == expectedTotal : "final total mismatch";
        for (int i = 0; i < numAccounts; i++) {
            assert engine.getBalance("acc-" + i) >= 0 : "negative balance";
        }
        assert engine.getAuditCacheSize() <= 128 : "audit cache overflow: " + engine.getAuditCacheSize();
    }

    private static void testAtomicIdempotentBatches() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("A", 1_000);
        engine.createAccount("B", 0);
        engine.createAccount("C", 0);

        // 1. Failing batch (step 3 overdraws C) must roll back steps 1 & 2 AND NOT pollute batchId
        List<TransferInstruction> badThenGood = List.of(
                new TransferInstruction("A", "B", 600, "s1"),
                new TransferInstruction("B", "C", 600, "s2"),
                new TransferInstruction("C", "A", 700, "s3-insufficient")
        );
        expectThrows(LedgerException.class, () -> engine.applySettlementBatch("batch-retryable", badThenGood));
        assert engine.getBalance("A") == 1_000 : "A should be rolled back";
        assert engine.getBalance("B") == 0 : "B should be rolled back";
        assert engine.getBalance("C") == 0 : "C should be rolled back";
        assert engine.queryLedger("A", 0, Long.MAX_VALUE, null, 10).items().isEmpty() : "rolled back entries leaked";

        // Fund C by 100 directly via new account or transfer from A? Let's create D and transfer 100 to C:
        engine.createAccount("D", 100);
        engine.transfer("D", "C", 100, "topup");

        // Now retrying the EXACT same batchId "batch-retryable" must succeed (including intra-batch chain A->B->C->A)!
        List<String> firstTxIds = engine.applySettlementBatch("batch-retryable", badThenGood);
        assert firstTxIds.size() == 3;
        assert engine.getBalance("A") == 1_100;
        assert engine.getBalance("B") == 0;
        assert engine.getBalance("C") == 0;

        // 2. Concurrent idempotent replay of same batchId across 8 threads
        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<List<String>>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                return engine.applySettlementBatch("batch-retryable", badThenGood);
            }));
        }
        start.countDown();
        for (Future<List<String>> f : futures) {
            assert f.get(5, TimeUnit.SECONDS).equals(firstTxIds) : "idempotent batch txIds mismatch";
        }
        pool.shutdownNow();
        assert engine.getBalance("A") == 1_100 : "duplicate batch mutated balance";
    }

    private static void testIndexedCursorQueryPerformanceAndStability() {
        LedgerEngine engine = new LedgerEngine(64);
        int numAccounts = 100;
        for (int i = 0; i < numAccounts; i++) {
            engine.createAccount("u-" + i, 1_000_000);
        }

        // Inject 50,000 entries across accounts and timestamps
        Random rnd = new Random(42);
        long baseTs = 1_700_000_000_000L;
        for (int i = 0; i < 50_000; i++) {
            String acc = "u-" + (i % numAccounts);
            long ts = baseTs + rnd.nextInt(1_000_000);
            engine.recordEntryForTesting(acc, "cp", (i % 2 == 0 ? 10 : -10), ts, "hist");
        }

        // SLA: 200 random account range queries MUST finish in < 250ms
        long t0 = System.nanoTime();
        for (int q = 0; q < 200; q++) {
            String acc = "u-" + rnd.nextInt(numAccounts);
            long from = baseTs + rnd.nextInt(400_000);
            long to = from + 300_000;
            PageResult p1 = engine.queryLedger(acc, from, to, null, 25);
            if (p1.nextCursor() != null) {
                engine.queryLedger(acc, from, to, p1.nextCursor(), 25);
            }
        }
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
        System.out.println("50k entries x 200 queries elapsed: " + elapsedMs + " ms (SLA < 250 ms)");
        assert elapsedMs < 250 : "Query SLA violated: " + elapsedMs + " ms";

        // Cursor stability under concurrent newer inserts + illegal cursor check
        expectThrows(IllegalArgumentException.class, () -> engine.queryLedger("u-0", 0, Long.MAX_VALUE, "bad-cursor", 10));
        expectThrows(IllegalArgumentException.class, () -> engine.queryLedger("u-0", 0, Long.MAX_VALUE, null, 0));
        expectThrows(IllegalArgumentException.class, () -> engine.queryLedger("u-0", 0, Long.MAX_VALUE, null, 201));

        LedgerEngine pagEngine = new LedgerEngine(64);
        pagEngine.createAccount("p", 10_000);
        Set<String> expectedIds = new HashSet<>();
        for (int i = 0; i < 15; i++) {
            // Include duplicate timestamps to verify tie-breaking on txId DESC!
            expectedIds.add(pagEngine.recordEntryForTesting("p", "cp", 100, 1000L + (i / 3), "n" + i));
        }

        List<LedgerEntry> collected = new ArrayList<>();
        String cur = null;
        int pageNum = 0;
        do {
            PageResult pr = pagEngine.queryLedger("p", 0, 2000L, cur, 4);
            collected.addAll(pr.items());
            cur = pr.nextCursor();
            pageNum++;
            if (pageNum == 1) {
                // Concurrent write of newer entries while paginating!
                pagEngine.recordEntryForTesting("p", "cp", 999, 1999L, "concurrent-new-1");
                pagEngine.recordEntryForTesting("p", "cp", 999, 1999L, "concurrent-new-2");
            }
        } while (cur != null);

        assert collected.size() == 15 : "Cursor stability broken: got " + collected.size() + " items instead of 15";
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < collected.size(); i++) {
            LedgerEntry e = collected.get(i);
            assert seen.add(e.txId()) : "Duplicate entry during pagination: " + e.txId();
            if (i > 0) {
                LedgerEntry prev = collected.get(i - 1);
                assert prev.timestampMs() > e.timestampMs()
                        || (prev.timestampMs() == e.timestampMs() && prev.txId().compareTo(e.txId()) > 0)
                        : "Ordering violated";
            }
        }
        assert seen.equals(expectedIds) : "Missing or unexpected items during pagination";
    }

    private static void testBoundedLruCacheAndThreadLocalHygiene() throws Exception {
        AuditCache cache = new AuditCache(3);
        cache.put("k1", new byte[]{1});
        cache.put("k2", new byte[]{2});
        cache.put("k3", new byte[]{3});
        // Touch k1 so k2 becomes least-recently-used
        byte[] g1 = cache.get("k1");
        assert g1 != null && g1[0] == 1;
        g1[0] = 99; // Mutate returned byte[] - must not corrupt cache
        assert cache.get("k1")[0] == 1 : "defensive copy missing";

        cache.put("k4", new byte[]{4});
        assert cache.size() == 3 : "LRU size exceeded maxEntries";
        assert cache.get("k2") == null : "k2 should have been evicted as LRU";
        assert cache.get("k1") != null && cache.get("k3") != null && cache.get("k4") != null;

        // ThreadLocal cleanup on normal exit, exception exit, nested context, and reused single-thread pool
        ExecutorService single = Executors.newSingleThreadExecutor();
        try {
            single.submit(() -> {
                assert AuditCache.currentRequestId() == null;
                String res = AuditCache.withRequestContext("req-1", () -> {
                    assert "req-1".equals(AuditCache.currentRequestId());
                    String nested = AuditCache.withRequestContext("req-nested", AuditCache::currentRequestId);
                    assert "req-nested".equals(nested);
                    assert "req-1".equals(AuditCache.currentRequestId());
                    return "ok";
                });
                assert "ok".equals(res);
                assert AuditCache.currentRequestId() == null : "leaked after normal return";

                expectThrows(RuntimeException.class, () -> AuditCache.withRequestContext("req-boom", () -> {
                    assert "req-boom".equals(AuditCache.currentRequestId());
                    throw new RuntimeException("boom");
                }));
                assert AuditCache.currentRequestId() == null : "leaked after exception";
            }).get(5, TimeUnit.SECONDS);

            // Next task on the exact same pooled thread MUST see null
            String nextSeen = single.submit(AuditCache::currentRequestId).get(5, TimeUnit.SECONDS);
            assert nextSeen == null : "ThreadLocal leaked across pooled tasks: " + nextSeen;
        } finally {
            single.shutdownNow();
        }
    }

    private static void testHttpConcurrencyMetricsBoundsAndLifecycle() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("acc1", 9_900);

        int port;
        try (LedgerHttpServer srv = new LedgerHttpServer(engine, 0, 4)) {
            assert srv.getActiveThreadsBound() == 4 : "bound mismatch";
            port = srv.start();
            HttpClient client = HttpClient.newHttpClient();

            long before = srv.getTotalRequests();
            int totalCalls = 80;
            ExecutorService reqPool = Executors.newFixedThreadPool(12);
            List<Future<Integer>> codes = new ArrayList<>();
            for (int i = 0; i < totalCalls; i++) {
                Callable<Integer> call = () -> client.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build(),
                        HttpResponse.BodyHandlers.ofString()
                ).statusCode();
                codes.add(reqPool.submit(call));
            }
            for (Future<Integer> f : codes) {
                assert f.get(10, TimeUnit.SECONDS) == 200;
            }
            reqPool.shutdownNow();

            long after = srv.getTotalRequests();
            assert (after - before) == totalCalls : "Atomic counter drift: " + (after - before) + " != " + totalCalls;

            HttpResponse<String> missing = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/nope")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assert missing.statusCode() == 404 : "expected 404, got " + missing.statusCode();

            HttpResponse<String> metrics = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assert metrics.statusCode() == 200 && metrics.body().contains("\"totalRequests\":");
        }
    }

    private static void expectThrows(Class<? extends Throwable> expected, Runnable action) {
        try {
            action.run();
        } catch (Throwable t) {
            if (expected.isInstance(t)) {
                return;
            }
            throw new AssertionError("Expected " + expected.getName() + " but got " + t, t);
        }
        throw new AssertionError("Expected " + expected.getName() + " to be thrown, but nothing was thrown");
    }
}
