package ledger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Self-tests for deadlock freedom, batch atomicity, cursor stability, LRU/ThreadLocal and HTTP bounds. */
public class HardeningTest {
    public static void main(String[] args) throws Exception {
        testConcurrentTransfersNoDeadlock();
        testBatchAtomicityAndIdempotency();
        testIndexedQueryAndStableCursor();
        testQueryPerformanceSLA();
        testAuditCacheLRUAndContextCleanup();
        testHttpServerMetricsAndShutdown();
        System.out.println("HARDENING_OK: all 6 hardening tests passed");
    }

    private static void testConcurrentTransfersNoDeadlock() throws Exception {
        LedgerEngine engine = new LedgerEngine(16);
        engine.createAccount("A", 1_000_000);
        engine.createAccount("B", 1_000_000);
        engine.createAccount("C", 1_000_000);
        long initialTotal = engine.getTotalSystemBalance();

        int threads = 16;
        int iterations = 1_500;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        AtomicInteger failures = new AtomicInteger();
        for (int t = 0; t < threads; t++) {
            final int id = t;
            futures.add(pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < iterations; i++) {
                        String from, to;
                        if (id % 3 == 0) {
                            from = "A"; to = "B";
                        } else if (id % 3 == 1) {
                            from = "B"; to = "A";
                        } else {
                            from = switch (i % 3) {
                                case 0 -> "A";
                                case 1 -> "B";
                                default -> "C";
                            };
                            to = switch (i % 3) {
                                case 0 -> "B";
                                case 1 -> "C";
                                default -> "A";
                            };
                        }
                        try {
                            engine.transfer(from, to, 1, "t" + i);
                        } catch (LedgerException ignored) {
                            // Insufficient balance is possible with the ring pattern.
                        }
                    }
                } catch (Exception e) {
                    failures.incrementAndGet();
                }
            }));
        }
        start.countDown();
        pool.shutdown();
        for (Future<?> f : futures) {
            f.get(20, TimeUnit.SECONDS);
        }
        assert failures.get() == 0 : "unexpected worker failure";
        assert engine.getTotalSystemBalance() == initialTotal : "total balance not conserved";
        for (String acc : List.of("A", "B", "C")) {
            assert engine.getBalance(acc) >= 0 : "negative balance";
        }
        PageResult aPage = engine.queryLedger("A", 0, Long.MAX_VALUE, null, 200);
        assert !aPage.items().isEmpty() : "missing ledger entries";
    }

    private static void testBatchAtomicityAndIdempotency() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("a", 1_000);
        engine.createAccount("b", 0);
        engine.createAccount("c", 0);

        try {
            engine.applySettlementBatch("  ", List.of());
            throw new AssertionError("blank batchId should fail");
        } catch (IllegalArgumentException expected) {
            // ok
        }

        // Chained intra-batch transfer with zero initial balance for b.
        List<String> ids = engine.applySettlementBatch("chained", List.of(
                new TransferInstruction("a", "b", 100, "1"),
                new TransferInstruction("b", "c", 100, "2")
        ));
        assert ids.size() == 2;
        assert engine.getBalance("a") == 900;
        assert engine.getBalance("b") == 0;
        assert engine.getBalance("c") == 100;

        // Failing batch at step 5 rolls back everything and does not poison batchId.
        try {
            engine.applySettlementBatch("rollback", List.of(
                    new TransferInstruction("a", "b", 10, "1"),
                    new TransferInstruction("b", "c", 10, "2"),
                    new TransferInstruction("c", "a", 10, "3"),
                    new TransferInstruction("a", "b", 10, "4"),
                    new TransferInstruction("c", "a", 999_999, "5")
            ));
            throw new AssertionError("expected LedgerException");
        } catch (LedgerException expected) {
            // ok
        }
        assert engine.getBalance("a") == 900;
        assert engine.getBalance("b") == 0;
        assert engine.getBalance("c") == 100;
        assert engine.getTotalSystemBalance() == 1_000;

        List<String> recovered = engine.applySettlementBatch("rollback", List.of(
                new TransferInstruction("a", "b", 10, "1")
        ));
        assert recovered.size() == 1;
        assert engine.getBalance("a") == 890;
        assert engine.getBalance("b") == 10;

        // Concurrent idempotent replay of the same batchId.
        List<TransferInstruction> payload = List.of(
                new TransferInstruction("a", "c", 50, "r1"),
                new TransferInstruction("c", "b", 25, "r2")
        );
        int threads = 20;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(1);
        List<Future<List<String>>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                latch.await();
                return engine.applySettlementBatch("replay", payload);
            }));
        }
        latch.countDown();
        List<String> first = futures.get(0).get(10, TimeUnit.SECONDS);
        for (Future<List<String>> f : futures) {
            assert f.get().equals(first) : "idempotent replay returned different txIds";
        }
        pool.shutdown();
        assert engine.getBalance("a") == 840;
        assert engine.getBalance("b") == 35;
        assert engine.getBalance("c") == 125;
        assert engine.getTotalSystemBalance() == 1_000;
    }

    private static void testIndexedQueryAndStableCursor() {
        LedgerEngine engine = new LedgerEngine(32);
        engine.createAccount("alice", 1_000_000);
        for (int i = 0; i < 100; i++) {
            engine.recordEntryForTesting("alice", "bob", -1, 1_700_000_000_000L + i, "n" + i);
            engine.recordEntryForTesting("other", "alice", 1, 1_700_000_000_000L + i, "x");
        }
        try {
            engine.queryLedger("alice", 0, Long.MAX_VALUE, "bad-cursor", 10);
            throw new AssertionError("invalid cursor should fail");
        } catch (IllegalArgumentException expected) {
            // ok
        }
        try {
            engine.queryLedger("alice", 0, Long.MAX_VALUE, null, 201);
            throw new AssertionError("limit > 200 should fail");
        } catch (IllegalArgumentException expected) {
            // ok
        }

        List<String> seen = new ArrayList<>();
        String cursor = null;
        int pageIndex = 0;
        do {
            PageResult page = engine.queryLedger("alice", 1_700_000_000_000L, 1_700_000_000_099L, cursor, 7);
            for (LedgerEntry e : page.items()) {
                assert e.accountId().equals("alice");
                seen.add(e.txId());
            }
            // Simulate a concurrent newer write between pages.
            if (pageIndex == 2) {
                engine.recordEntryForTesting("alice", "bob", -1, 1_800_000_000_000L, "newer");
            }
            cursor = page.nextCursor();
            pageIndex++;
        } while (cursor != null && pageIndex < 50);

        assert seen.size() == 100 : "expected 100 entries, got " + seen.size();
        assert new HashSet<>(seen).size() == 100 : "duplicate entries across pages";

        // Strict DESC ordering by (timestampMs, txId).
        List<LedgerEntry> all = new ArrayList<>();
        String c = null;
        do {
            PageResult p = engine.queryLedger("alice", 0, Long.MAX_VALUE, c, 13);
            all.addAll(p.items());
            c = p.nextCursor();
        } while (c != null);
        for (int i = 1; i < all.size(); i++) {
            LedgerEntry prev = all.get(i - 1);
            LedgerEntry cur = all.get(i);
            assert prev.timestampMs() > cur.timestampMs()
                    || (prev.timestampMs() == cur.timestampMs()
                        && prev.txId().compareTo(cur.txId()) > 0) : "ordering violation";
        }
    }

    private static void testQueryPerformanceSLA() {
        LedgerEngine engine = new LedgerEngine(16);
        final int accounts = 100;
        final int entriesPerAccount = 500;
        for (int a = 0; a < accounts; a++) {
            engine.createAccount("acc-" + a, 0);
        }
        long base = 1_700_000_000_000L;
        for (int a = 0; a < accounts; a++) {
            for (int i = 0; i < entriesPerAccount; i++) {
                engine.recordEntryForTesting("acc-" + a, "other", 1, base + i * 1000L, "n" + i);
            }
        }
        long start = System.nanoTime();
        for (int q = 0; q < 200; q++) {
            int a = (q * 37) % accounts;
            long from = base + (q % 100) * 1000L;
            long to = from + 20_000L;
            PageResult page = engine.queryLedger("acc-" + a, from, to, null, 20);
            assert page.items().size() <= 20;
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assert elapsedMs < 250 : "query SLA violated: 200 queries took " + elapsedMs + "ms";
        System.out.println("  200 queries over 50,000 entries: " + elapsedMs + "ms");
    }

    private static void testAuditCacheLRUAndContextCleanup() {
        AuditCache cache = new AuditCache(3);
        cache.put("a", "1".getBytes());
        cache.put("b", "2".getBytes());
        cache.put("c", "3".getBytes());
        assert new String(cache.get("a")).equals("1"); // mark a as most recently used
        byte[] payload = cache.get("b");
        payload[0] = 'X';
        assert new String(cache.get("b")).equals("2") : "defensive copy violated";
        cache.put("d", "4".getBytes());
        assert cache.size() <= 3;
        // Recency order before put(d): c (LRU), a, b (MRU).
        assert cache.get("c") == null : "LRU eviction failed";
        assert cache.get("a") != null && cache.get("b") != null;

        assert AuditCache.currentRequestId() == null;
        String result = AuditCache.withRequestContext("req-1", () -> {
            assert "req-1".equals(AuditCache.currentRequestId());
            return AuditCache.withRequestContext("req-2", () -> {
                assert "req-2".equals(AuditCache.currentRequestId());
                return "ok";
            });
        });
        assert "ok".equals(result);
        assert AuditCache.currentRequestId() == null : "ThreadLocal not cleaned";

        try {
            AuditCache.withRequestContext("boom", () -> {
                throw new IllegalStateException("x");
            });
            throw new AssertionError("expected exception");
        } catch (IllegalStateException expected) {
            // ok
        }
        assert AuditCache.currentRequestId() == null : "ThreadLocal leaked after exception";

        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            pool.submit(() -> {
                assert AuditCache.withRequestContext("pool-1", () -> AuditCache.currentRequestId())
                        .equals("pool-1");
            }).get();
            String second = pool.submit(() -> AuditCache.currentRequestId()).get();
            assert second == null : "ThreadLocal leaked across pooled thread: " + second;
        } catch (Exception e) {
            throw new AssertionError(e);
        } finally {
            pool.shutdown();
        }
    }

    private static void testHttpServerMetricsAndShutdown() throws Exception {
        LedgerEngine engine = new LedgerEngine(16);
        engine.createAccount("u1", 4_200);
        try (LedgerHttpServer srv = new LedgerHttpServer(engine, 0, 4)) {
            int port = srv.start();
            assert srv.getActiveThreadsBound() == 4;
            HttpClient client = HttpClient.newHttpClient();
            HttpRequest health = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build();
            HttpResponse<String> r = client.send(health, HttpResponse.BodyHandlers.ofString());
            assert r.statusCode() == 200 && r.body().contains("ok");

            long before = srv.getTotalRequests();
            int n = 100;
            ExecutorService pool = Executors.newFixedThreadPool(20);
            List<Future<HttpResponse<String>>> futures = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                futures.add(pool.submit(() -> client.send(health, HttpResponse.BodyHandlers.ofString())));
            }
            for (Future<HttpResponse<String>> f : futures) {
                assert f.get(10, TimeUnit.SECONDS).statusCode() == 200;
            }
            pool.shutdown();
            assert srv.getTotalRequests() - before == n : "request counter lost increments";

            HttpResponse<String> metrics = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assert metrics.statusCode() == 200;
            assert metrics.body().contains("\"totalRequests\":" + srv.getTotalRequests());

            HttpResponse<String> missing = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/nope")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assert missing.statusCode() == 404;
        }
    }
}
