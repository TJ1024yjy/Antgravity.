package ledger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class ComprehensiveTest {
    public static void main(String[] args) throws Exception {
        testDeadlockFreeAndConservation();
        testBatchAtomicityChainingAndIdempotency();
        testIndexQuerySlaAndStableCursor();
        testAuditCacheLruAndThreadLocal();
        testHttpBoundedAndAtomicMetrics();
        System.out.println("COMPREHENSIVE_OK: all Task 04 tests passed");
    }

    private static void testDeadlockFreeAndConservation() throws Exception {
        LedgerEngine engine = new LedgerEngine(256);
        engine.createAccount("A", 1_000_000);
        engine.createAccount("B", 1_000_000);
        engine.createAccount("C", 1_000_000);

        // Self-transfer rejected
        boolean threw = false;
        try {
            engine.transfer("A", "A", 10, "self");
        } catch (IllegalArgumentException e) {
            threw = true;
        }
        assert threw : "expected self-transfer error";

        int threads = 16;
        int iters = 400;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        String[] accs = {"A", "B", "C"};
        for (int t = 0; t < threads; t++) {
            int tid = t;
            futures.add(pool.submit(() -> {
                start.await();
                for (int i = 0; i < iters; i++) {
                    String from = accs[(tid + i) % 3];
                    String to = accs[(tid + i + 1) % 3];
                    if (tid % 2 == 0) {
                        engine.transfer(from, to, 1, "ring");
                    } else {
                        engine.transfer(to, from, 1, "rev");
                    }
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();

        assert engine.getTotalSystemBalance() == 3_000_000 : "total balance not conserved!";
        assert engine.getBalance("A") >= 0 && engine.getBalance("B") >= 0 && engine.getBalance("C") >= 0;
    }

    private static void testBatchAtomicityChainingAndIdempotency() throws Exception {
        LedgerEngine engine = new LedgerEngine(128);
        engine.createAccount("a", 100);
        engine.createAccount("b", 0);
        engine.createAccount("c", 0);

        // Failing batch must rollback and not pollute batchId
        boolean failed = false;
        try {
            engine.applySettlementBatch("b1", List.of(
                    new TransferInstruction("a", "b", 100, "s1"),
                    new TransferInstruction("b", "c", 100, "s2"),
                    new TransferInstruction("c", "a", 200, "fail")
            ));
        } catch (LedgerException e) {
            failed = true;
        }
        assert failed : "expected batch failure";
        assert engine.getBalance("a") == 100;
        assert engine.getBalance("b") == 0;
        assert engine.getBalance("c") == 0;
        assert engine.queryLedger("a", 0, Long.MAX_VALUE, null, 10).items().isEmpty();

        // Retry same batchId with valid chained transfers concurrently
        List<TransferInstruction> chain = List.of(
                new TransferInstruction("a", "b", 100, "s1"),
                new TransferInstruction("b", "c", 100, "s2")
        );
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<List<String>>> futs = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futs.add(pool.submit(() -> engine.applySettlementBatch("b1", chain)));
        }
        List<String> first = futs.get(0).get();
        for (Future<List<String>> f : futs) {
            assert f.get().equals(first) : "idempotent batch returned different txIds";
        }
        pool.shutdown();

        assert engine.getBalance("a") == 0;
        assert engine.getBalance("b") == 0;
        assert engine.getBalance("c") == 100;
        assert engine.getTotalSystemBalance() == 100;
    }

    private static void testIndexQuerySlaAndStableCursor() {
        LedgerEngine engine = new LedgerEngine(64);
        int numAccounts = 50;
        for (int i = 0; i < numAccounts; i++) {
            engine.createAccount("u" + i, 10_000);
        }
        Random rnd = new Random(42);
        for (int i = 0; i < 50_000; i++) {
            engine.recordEntryForTesting("u" + (i % numAccounts), "cp", 10, 1_000_000L + rnd.nextInt(100_000), "n");
        }

        long t0 = System.nanoTime();
        for (int i = 0; i < 200; i++) {
            String acc = "u" + rnd.nextInt(numAccounts);
            long from = 1_000_000L + rnd.nextInt(20_000);
            PageResult pr = engine.queryLedger(acc, from, from + 50_000L, null, 20);
            assert pr.items().size() <= 20;
        }
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
        assert elapsedMs < 250 : "queryLedger SLA exceeded: " + elapsedMs + "ms";

        // Stable cursor pagination with concurrent newer insert
        LedgerEngine e2 = new LedgerEngine(64);
        e2.createAccount("p", 0);
        Set<String> expectedIds = new HashSet<>();
        for (int i = 0; i < 15; i++) {
            expectedIds.add(e2.recordEntryForTesting("p", "cp", 1, 1000 + i, "init"));
        }
        List<String> collected = new ArrayList<>();
        PageResult p1 = e2.queryLedger("p", 0, Long.MAX_VALUE, null, 5);
        p1.items().forEach(it -> collected.add(it.txId()));
        // Insert newer entry during pagination
        e2.recordEntryForTesting("p", "cp", 1, 9999, "new-entry");
        String cursor = p1.nextCursor();
        while (cursor != null) {
            PageResult pn = e2.queryLedger("p", 0, Long.MAX_VALUE, cursor, 5);
            pn.items().forEach(it -> collected.add(it.txId()));
            cursor = pn.nextCursor();
        }
        assert collected.size() == 15 : "expected 15 entries without dup/gap, got " + collected.size();
        assert new HashSet<>(collected).equals(expectedIds);

        boolean badCursor = false;
        try {
            e2.queryLedger("p", 0, Long.MAX_VALUE, "not-a-cursor", 5);
        } catch (IllegalArgumentException e) {
            badCursor = true;
        }
        assert badCursor : "expected IllegalArgumentException for invalid cursor";
    }

    private static void testAuditCacheLruAndThreadLocal() throws Exception {
        AuditCache cache = new AuditCache(3);
        cache.put("k1", "v1".getBytes(StandardCharsets.UTF_8));
        cache.put("k2", "v2".getBytes(StandardCharsets.UTF_8));
        cache.put("k3", "v3".getBytes(StandardCharsets.UTF_8));
        // Touch k1 so k2 becomes LRU
        assert cache.get("k1") != null;
        cache.put("k4", "v4".getBytes(StandardCharsets.UTF_8));
        assert cache.size() == 3;
        assert cache.get("k2") == null : "expected k2 evicted as LRU";
        assert cache.get("k1") != null;

        // ThreadLocal cleanup on normal return and exception
        ExecutorService single = Executors.newSingleThreadExecutor();
        single.submit(() -> AuditCache.withRequestContext("req-1", () -> {
            assert "req-1".equals(AuditCache.currentRequestId());
            return null;
        })).get();
        single.submit(() -> {
            assert AuditCache.currentRequestId() == null : "ThreadLocal leaked after normal return";
            try {
                AuditCache.withRequestContext("req-err", () -> {
                    throw new RuntimeException("boom");
                });
            } catch (RuntimeException ignored) {
            }
            assert AuditCache.currentRequestId() == null : "ThreadLocal leaked after exception";
        }).get();
        single.shutdown();
    }

    private static void testHttpBoundedAndAtomicMetrics() throws Exception {
        LedgerEngine engine = new LedgerEngine(32);
        engine.createAccount("u1", 500);
        try (LedgerHttpServer srv = new LedgerHttpServer(engine, 0, 4)) {
            assert srv.getActiveThreadsBound() == 4;
            int port = srv.start();
            HttpClient client = HttpClient.newHttpClient();
            int total = 80;
            ExecutorService pool = Executors.newFixedThreadPool(8);
            List<Future<Integer>> futs = new ArrayList<>();
            for (int i = 0; i < total; i++) {
                futs.add(pool.submit(() -> client.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build(),
                        HttpResponse.BodyHandlers.ofString()
                ).statusCode()));
            }
            for (Future<Integer> f : futs) {
                assert f.get() == 200;
            }
            pool.shutdown();
            assert srv.getTotalRequests() == total : "expected " + total + ", got " + srv.getTotalRequests();
        }
    }
}
