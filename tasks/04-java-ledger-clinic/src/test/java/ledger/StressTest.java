package ledger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Self-written stress tests for task-04 (PROBLEM.md SLA verification).
 */
public class StressTest {
    private static int failures = 0;

    public static void main(String[] args) throws Exception {
        testTransferValidation();
        testConcurrentBidirectionalNoDeadlock();
        testRingTransfersConservation();
        testBatchAtomicAllOrNothing();
        testBatchChainTransfers();
        testBatchIdempotency();
        testFailedBatchDoesNotPolluteBatchId();
        testQueryPaginationStabilityAndKeyset();
        testQueryValidation();
        testQueryPerfSLA();
        testAuditCacheLRU();
        testRequestContextNoLeak();
        testHttpMetricsAndBoundedPool();

        if (failures == 0) {
            System.out.println("STRESS_OK: all tests passed");
        } else {
            System.out.println("STRESS_FAILED: " + failures + " failure(s)");
            System.exit(1);
        }
    }

    private static void check(boolean cond, String msg) {
        if (!cond) {
            failures++;
            System.out.println("FAIL: " + msg);
        }
    }

    private static void testTransferValidation() {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("a", 1_000);
        engine.createAccount("b", 1_000);
        try {
            engine.transfer("a", "b", 0, "x");
            check(false, "zero amount should throw");
        } catch (RuntimeException expected) { }
        try {
            engine.transfer("a", "b", -5, "x");
            check(false, "negative amount should throw");
        } catch (RuntimeException expected) { }
        try {
            engine.transfer("a", "a", 100, "x");
            check(false, "self transfer should throw");
        } catch (RuntimeException expected) { }
        try {
            engine.transfer("a", "ghost", 100, "x");
            check(false, "missing account should throw");
        } catch (RuntimeException expected) { }
        try {
            engine.transfer("a", "b", 10_000, "x");
            check(false, "insufficient balance should throw");
        } catch (LedgerException expected) { }
        check(engine.getBalance("a") == 1_000, "balance must be untouched after failures");
        check(engine.getTotalSystemBalance() == 2_000, "total untouched");
    }

    private static void testConcurrentBidirectionalNoDeadlock() throws Exception {
        LedgerEngine engine = new LedgerEngine(1024);
        engine.createAccount("A", 1_000_000);
        engine.createAccount("B", 1_000_000);
        int threads = 16;
        int perThread = 300;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CyclicBarrier barrier = new CyclicBarrier(threads);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicBoolean ok = new AtomicBoolean(true);
        for (int t = 0; t < threads; t++) {
            final int id = t;
            pool.submit(() -> {
                try {
                    barrier.await();
                    for (int i = 0; i < perThread; i++) {
                        if (id % 2 == 0) {
                            engine.transfer("A", "B", 1, "ab");
                        } else {
                            engine.transfer("B", "A", 1, "ba");
                        }
                    }
                } catch (Exception e) {
                    ok.set(false);
                    e.printStackTrace();
                } finally {
                    done.countDown();
                }
            });
        }
        check(done.await(15, TimeUnit.SECONDS), "bidirectional transfers must not deadlock");
        pool.shutdownNow();
        check(ok.get(), "no transfer errors");
        check(engine.getTotalSystemBalance() == 2_000_000, "total conserved");
        long a = engine.getBalance("A");
        long b = engine.getBalance("B");
        check(a + b == 2_000_000, "A+B conserved");
    }

    private static void testRingTransfersConservation() throws Exception {
        LedgerEngine engine = new LedgerEngine(1024);
        engine.createAccount("A", 500_000);
        engine.createAccount("B", 500_000);
        engine.createAccount("C", 500_000);
        int threads = 12;
        int perThread = 400;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicBoolean ok = new AtomicBoolean(true);
        String[] ring = {"A", "B", "C"};
        AtomicLong totalMoved = new AtomicLong();
        for (int t = 0; t < threads; t++) {
            final int id = t;
            pool.submit(() -> {
                try {
                    for (int i = 0; i < perThread; i++) {
                        String from = ring[id % 3];
                        String to = ring[(id + 1) % 3];
                        engine.transfer(from, to, 10, "ring");
                        totalMoved.addAndGet(10);
                    }
                } catch (Exception e) {
                    ok.set(false);
                    e.printStackTrace();
                } finally {
                    done.countDown();
                }
            });
        }
        check(done.await(15, TimeUnit.SECONDS), "ring transfers must not deadlock");
        pool.shutdownNow();
        check(ok.get(), "ring transfers should succeed (enough balance)");
        check(engine.getTotalSystemBalance() == 1_500_000, "ring total conserved");
        // ledger entries written: every transfer writes both legs
        PageResult pa = engine.queryLedger("A", 0, Long.MAX_VALUE, null, 200);
        check(!pa.items().isEmpty(), "A has entries");
    }

    private static void testBatchAtomicAllOrNothing() {
        LedgerEngine engine = new LedgerEngine(128);
        engine.createAccount("a", 1_000);
        engine.createAccount("b", 1_000);
        engine.createAccount("c", 0);
        try {
            engine.applySettlementBatch("batch-fail", List.of(
                    new TransferInstruction("a", "b", 100, "ok1"),
                    new TransferInstruction("a", "b", 100, "ok2"),
                    new TransferInstruction("a", "c", 10_000, "boom")
            ));
            check(false, "batch must fail");
        } catch (RuntimeException expected) { }
        check(engine.getBalance("a") == 1_000, "a rolled back");
        check(engine.getBalance("b") == 1_000, "b rolled back");
        check(engine.getBalance("c") == 0, "c untouched");
        PageResult p = engine.queryLedger("a", 0, Long.MAX_VALUE, null, 10);
        check(p.items().isEmpty(), "no ledger entries after rollback");
    }

    private static void testBatchChainTransfers() {
        LedgerEngine engine = new LedgerEngine(128);
        engine.createAccount("A", 100);
        engine.createAccount("B", 0);
        engine.createAccount("C", 0);
        List<String> ids = engine.applySettlementBatch("chain-1", List.of(
                new TransferInstruction("A", "B", 100, "s1"),
                new TransferInstruction("B", "C", 100, "s2")
        ));
        check(ids.size() == 2, "chain batch ok");
        check(engine.getBalance("A") == 0, "A drained");
        check(engine.getBalance("B") == 0, "B pass-through");
        check(engine.getBalance("C") == 100, "C received");
        check(engine.getTotalSystemBalance() == 100, "chain conserved");
    }

    private static void testBatchIdempotency() throws Exception {
        LedgerEngine engine = new LedgerEngine(128);
        engine.createAccount("a", 1_000);
        engine.createAccount("b", 1_000);
        List<String> first = engine.applySettlementBatch("dup-1", List.of(
                new TransferInstruction("a", "b", 100, "x")));
        List<String> second = engine.applySettlementBatch("dup-1", List.of(
                new TransferInstruction("a", "b", 100, "x")));
        check(first.equals(second), "same batch id returns same txIds");
        check(engine.getBalance("a") == 900, "no double deduction");
        check(engine.getBalance("b") == 1_100, "no double credit");

        // concurrent replay
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<java.util.concurrent.Future<List<String>>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futures.add(pool.submit(() -> engine.applySettlementBatch("dup-2",
                    List.of(new TransferInstruction("a", "b", 50, "y")))));
        }
        List<String> expected = null;
        for (var f : futures) {
            List<String> got = f.get(5, TimeUnit.SECONDS);
            if (expected == null) expected = got;
            if (!expected.equals(got)) check(false, "concurrent batch replay mismatch");
        }
        pool.shutdownNow();
        check(engine.getBalance("a") == 850, "concurrent replay applied once: " + engine.getBalance("a"));
        check(engine.getBalance("b") == 1_150, "concurrent replay credited once");
    }

    private static void testFailedBatchDoesNotPolluteBatchId() {
        LedgerEngine engine = new LedgerEngine(128);
        engine.createAccount("a", 100);
        engine.createAccount("b", 0);
        try {
            engine.applySettlementBatch("retry-me", List.of(
                    new TransferInstruction("a", "b", 500, "too much")));
            check(false, "must fail");
        } catch (RuntimeException expected) { }
        // balance ok now (still 100) -> retry with valid amount succeeds
        List<String> ids = engine.applySettlementBatch("retry-me", List.of(
                new TransferInstruction("a", "b", 100, "ok now")));
        check(ids.size() == 1, "failed batchId reusable");
        check(engine.getBalance("a") == 0, "retry applied");
    }

    private static void testQueryPaginationStabilityAndKeyset() {
        LedgerEngine engine = new LedgerEngine(4096);
        engine.createAccount("p", 0);
        for (int i = 0; i < 500; i++) {
            engine.recordEntryForTesting("p", "q", 1, 1_700_000_000_000L + i * 10, "n" + i);
        }
        List<String> seen = new ArrayList<>();
        String cursor = null;
        int pages = 0;
        do {
            PageResult page = engine.queryLedger("p", 0, Long.MAX_VALUE, cursor, 50);
            for (LedgerEntry e : page.items()) {
                seen.add(e.txId());
            }
            pages++;
            cursor = page.nextCursor();
            // interleave new writes with NEWER timestamps between pages
            if (pages == 2) {
                engine.recordEntryForTesting("p", "q", 1,
                        1_700_000_000_000L + 500 * 10 + 5, "newer");
            }
        } while (cursor != null && pages < 30);
        // Keyset semantics: the newer entry injected mid-pagination sits
        // ABOVE the cursor, so later pages must neither duplicate nor lose
        // any of the 500 original entries below the cursor.
        check(pages == 10, "pages count " + pages);
        check(seen.size() == 500, "no duplicate/missing entries across pages: " + seen.size());
        check(seen.stream().distinct().count() == seen.size(), "no duplicate txIds");

        // deterministic ordering within pages: timestampMs DESC, txId DESC
        LedgerEngine e2 = new LedgerEngine(128);
        e2.createAccount("z", 0);
        for (int i = 0; i < 30; i++) {
            e2.recordEntryForTesting("z", "q", 1, 1000L + (i % 5) * 10, "n" + i);
        }
        PageResult page1 = e2.queryLedger("z", 0, Long.MAX_VALUE, null, 200);
        boolean sorted = true;
        for (int i = 1; i < page1.items().size(); i++) {
            LedgerEntry prev = page1.items().get(i - 1);
            LedgerEntry cur = page1.items().get(i);
            if (prev.timestampMs() < cur.timestampMs()
                    || (prev.timestampMs() == cur.timestampMs()
                        && prev.txId().compareTo(cur.txId()) < 0)) {
                sorted = false;
            }
        }
        check(sorted, "sort order ts DESC, txId DESC");
        check(page1.nextCursor() == null, "all items in one page -> null cursor");
    }

    private static void testQueryValidation() {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("v", 0);
        engine.recordEntryForTesting("v", "x", 1, 1000, "n");
        try {
            engine.queryLedger("v", 0, Long.MAX_VALUE, null, 0);
            check(false, "limit 0 should throw");
        } catch (IllegalArgumentException expected) { }
        try {
            engine.queryLedger("v", 0, Long.MAX_VALUE, null, 201);
            check(false, "limit 201 should throw");
        } catch (IllegalArgumentException expected) { }
        try {
            engine.queryLedger("v", 0, Long.MAX_VALUE, "bogus", 10);
            check(false, "invalid cursor should throw");
        } catch (IllegalArgumentException expected) { }
        try {
            engine.queryLedger("v", 0, Long.MAX_VALUE, "123:", 10);
            check(false, "invalid cursor (empty tx) should throw");
        } catch (IllegalArgumentException expected) { }
        // unknown account -> empty result
        PageResult p = engine.queryLedger("ghost", 0, Long.MAX_VALUE, null, 10);
        check(p.items().isEmpty() && p.nextCursor() == null, "unknown account empty");
        // time filter
        PageResult mid = engine.queryLedger("v", 1000, 1000, null, 10);
        check(mid.items().size() == 1, "time filter inclusive");
        PageResult none = engine.queryLedger("v", 2000, 3000, null, 10);
        check(none.items().isEmpty(), "out of range empty");
    }

    private static void testQueryPerfSLA() {
        LedgerEngine engine = new LedgerEngine(2048);
        // 50,000 entries across 100 accounts and many timestamps
        for (int i = 0; i < 50_000; i++) {
            String acc = "acct-" + (i % 100);
            long ts = 1_600_000_000_000L + (long) i * 7;
            engine.recordEntryForTesting(acc, "sys", i % 3 == 0 ? 5 : -3, ts, "e" + i);
        }
        long t0 = System.nanoTime();
        for (int q = 0; q < 200; q++) {
            String acc = "acct-" + ThreadLocalRandom.current().nextInt(100);
            long from = 1_600_000_000_000L + ThreadLocalRandom.current().nextLong(350_000);
            long to = from + ThreadLocalRandom.current().nextLong(100_000);
            String cursor = null;
            // walk a couple of pages per query like real usage
            PageResult page = engine.queryLedger(acc, from, to, cursor, 100);
            if (page.nextCursor() != null) {
                engine.queryLedger(acc, from, to, page.nextCursor(), 100);
            }
        }
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
        check(elapsedMs < 250, "200 paginated queries must be < 250ms, took " + elapsedMs + "ms");
    }

    private static void testAuditCacheLRU() {
        AuditCache cache = new AuditCache(10);
        for (int i = 0; i < 100; i++) {
            cache.put("k" + i, ("v" + i).getBytes());
        }
        check(cache.size() == 10, "cache bounded: " + cache.size());
        check(cache.get("k99") != null, "newest retained");
        check(cache.get("k0") == null, "oldest evicted");
        // LRU recency: get(k90) protects it from eviction
        cache.get("k90");
        for (int i = 100; i < 109; i++) {
            cache.put("k" + i, ("v" + i).getBytes());
        }
        check(cache.get("k90") != null, "recently used key retained");
        // defensive copy
        byte[] got = cache.get("k90");
        got[0] = 'X';
        check(cache.get("k90")[0] != 'X', "returned array is a copy");
        // concurrent hammering keeps bound
        ExecutorService pool = Executors.newFixedThreadPool(8);
        for (int t = 0; t < 8; t++) {
            pool.submit(() -> {
                for (int i = 0; i < 5000; i++) {
                    cache.put("c" + ThreadLocalRandom.current().nextInt(50), new byte[16]);
                    cache.get("c" + ThreadLocalRandom.current().nextInt(50));
                }
            });
        }
        pool.shutdown();
        try {
            pool.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        check(cache.size() <= 10, "cache bound under concurrency: " + cache.size());
    }

    private static void testRequestContextNoLeak() {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch done = new CountDownLatch(200);
        AtomicBoolean leaked = new AtomicBoolean(false);
        for (int i = 0; i < 200; i++) {
            final int id = i;
            pool.submit(() -> {
                try {
                    String out = AuditCache.withRequestContext("req-" + id,
                            () -> AuditCache.currentRequestId());
                    if (!("req-" + id).equals(out)) leaked.set(true);
                    if (AuditCache.currentRequestId() != null) leaked.set(true);
                    // exception path
                    try {
                        AuditCache.withRequestContext("boom-" + id, () -> {
                            throw new IllegalStateException("x");
                        });
                    } catch (IllegalStateException expected) { }
                    if (AuditCache.currentRequestId() != null) leaked.set(true);
                } finally {
                    done.countDown();
                }
            });
        }
        try {
            check(done.await(10, TimeUnit.SECONDS), "context tasks finished");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        pool.shutdownNow();
        check(!leaked.get(), "no ThreadLocal context leak across pooled tasks");
        check(AuditCache.currentRequestId() == null, "main thread untouched");
        // nested contexts restore
        String nested = AuditCache.withRequestContext("outer", () ->
                AuditCache.withRequestContext("inner", () -> AuditCache.currentRequestId())
                        + ":" + AuditCache.currentRequestId());
        check(nested.equals("inner:outer"), "nested context restore: " + nested);
        check(AuditCache.currentRequestId() == null, "cleanup after nested");
    }

    private static void testHttpMetricsAndBoundedPool() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("h1", 42);
        int maxThreads = 4;
        try (LedgerHttpServer srv = new LedgerHttpServer(engine, 0, maxThreads)) {
            int port = srv.start();
            check(srv.getActiveThreadsBound() == maxThreads, "active threads bound");
            HttpClient client = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .build();
            int n = 200;
            ExecutorService pool = Executors.newFixedThreadPool(16);
            CountDownLatch done = new CountDownLatch(n);
            for (int i = 0; i < n; i++) {
                pool.submit(() -> {
                    try {
                        HttpResponse<String> r = client.send(
                                HttpRequest.newBuilder(URI.create(
                                                "http://127.0.0.1:" + port + "/health")).GET().build(),
                                HttpResponse.BodyHandlers.ofString());
                        if (r.statusCode() != 200) {
                            check(false, "health status " + r.statusCode());
                        }
                    } catch (Exception e) {
                        check(false, "request failed: " + e.getMessage());
                    } finally {
                        done.countDown();
                    }
                });
            }
            check(done.await(20, TimeUnit.SECONDS), "all concurrent /health complete");
            pool.shutdownNow();
            long total = srv.getTotalRequests();
            check(total == n, "totalRequests exact: " + total + " vs " + n);

            HttpResponse<String> metrics = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            check(metrics.statusCode() == 200 && metrics.body().contains("totalRequests"),
                    "metrics body: " + metrics.body());

            HttpResponse<String> missing = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/nope")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            check(missing.statusCode() == 404, "missing account 404");
        }
        // port released: starting a new server on any port works (implicit).
    }
}
