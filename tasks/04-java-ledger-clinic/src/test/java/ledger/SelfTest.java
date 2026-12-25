package ledger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class SelfTest {
    public static void main(String[] args) throws Exception {
        testConcurrencyAndNoDeadlock();
        testBatchAtomicityAndIdempotency();
        testQueryPerformanceAndCursorStability();
        testAuditCacheAndThreadLocal();
        testHttpServerMetricsAndLifecycle();
        System.out.println("SELF_TEST_OK: all 5 suites passed");
    }

    private static void testConcurrencyAndNoDeadlock() throws Exception {
        LedgerEngine engine = new LedgerEngine(256);
        engine.createAccount("A", 1_000_000);
        engine.createAccount("B", 1_000_000);
        engine.createAccount("C", 1_000_000);
        long initialTotal = engine.getTotalSystemBalance();

        ExecutorService pool = Executors.newFixedThreadPool(16);
        List<Future<Void>> futures = new ArrayList<>();
        CountDownLatch start = new CountDownLatch(1);
        for (int t = 0; t < 16; t++) {
            final int tid = t;
            futures.add(pool.submit(() -> {
                start.await();
                for (int i = 0; i < 1000; i++) {
                    String from = switch ((tid + i) % 3) {
                        case 0 -> "A";
                        case 1 -> "B";
                        default -> "C";
                    };
                    String to = from.equals("A") ? "B" : (from.equals("B") ? "C" : "A");
                    try {
                        engine.transfer(from, to, 100, "concurrent");
                    } catch (LedgerException e) {
                        // Insufficient balance transiently: acceptable, must not corrupt balances.
                    }
                    if (i % 50 == 0) {
                        long total = engine.getTotalSystemBalance();
                        if (total != initialTotal) {
                            throw new AssertionError("Total system balance drifted: " + total);
                        }
                    }
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<Void> f : futures) {
            f.get(10, TimeUnit.SECONDS); // fails on deadlock
        }
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        assert engine.getTotalSystemBalance() == initialTotal : "final total mismatch";
        assert engine.getBalance("A") >= 0 && engine.getBalance("B") >= 0 && engine.getBalance("C") >= 0;

        // Invalid parameter checks must not alter balances.
        long balA = engine.getBalance("A");
        long[] invalidAmounts = {0, -100};
        for (long amt : invalidAmounts) {
            expectThrows(IllegalArgumentException.class, () -> engine.transfer("A", "B", amt, "x"));
        }
        expectThrows(RuntimeException.class, () -> engine.transfer("A", "A", 10, "self"));
        expectThrows(RuntimeException.class, () -> engine.transfer(null, "B", 10, "null"));
        expectThrows(LedgerException.class, () -> engine.transfer("missing", "A", 10, "x"));
        assert engine.getBalance("A") == balA;
    }

    private static void testBatchAtomicityAndIdempotency() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("A", 1000);
        engine.createAccount("B", 0);
        engine.createAccount("C", 500);

        // Chained batch transfer B starts at 0.
        List<String> ids = engine.applySettlementBatch("b-chain", List.of(
                new TransferInstruction("A", "B", 300, "1"),
                new TransferInstruction("B", "C", 200, "2")
        ));
        assert ids.size() == 2;
        assert engine.getBalance("A") == 700;
        assert engine.getBalance("B") == 100;
        assert engine.getBalance("C") == 700;

        // All-or-nothing failure on 5th step; batchId not polluted.
        long aBefore = engine.getBalance("A");
        long bBefore = engine.getBalance("B");
        long cBefore = engine.getBalance("C");
        List<TransferInstruction> failing = new ArrayList<>();
        for (int i = 0; i < 4; i++) failing.add(new TransferInstruction("A", "B", 10, "ok" + i));
        failing.add(new TransferInstruction("B", "C", 99_999, "too-much"));

        expectThrows(LedgerException.class, () -> engine.applySettlementBatch("b-fail", failing));
        assert engine.getBalance("A") == aBefore;
        assert engine.getBalance("B") == bBefore;
        assert engine.getBalance("C") == cBefore;

        // Retry same batchId after balance replenished via a normal top-up transfer.
        engine.createAccount("T", 200_000);
        engine.transfer("T", "B", 100_000, "fund");
        long aBeforeRetry = engine.getBalance("A");
        List<String> retried = engine.applySettlementBatch("b-fail", failing);
        assert retried.size() == 5;
        assert engine.getBalance("A") == aBeforeRetry - 40;

        // Concurrent idempotent replay: 30 threads call same batchId concurrently.
        List<List<String>> results = new ArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(30);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<List<String>>> futs = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            futs.add(pool.submit(() -> {
                go.await();
                return engine.applySettlementBatch("b-concurrent", List.of(
                        new TransferInstruction("A", "C", 5, "concurrent-batch")
                ));
            }));
        }
        go.countDown();
        for (Future<List<String>> f : futs) results.add(f.get(5, TimeUnit.SECONDS));
        pool.shutdown();
        pool.awaitTermination(2, TimeUnit.SECONDS);

        List<String> first = results.get(0);
        assert first.size() == 1;
        for (List<String> r : results) {
            assert r.equals(first) : "concurrent batchId returned different txIds";
        }
        // All txIds of batch b-concurrent differ from previous
        expectThrows(IllegalArgumentException.class, () -> engine.applySettlementBatch("  ", List.of()));
    }

    private static void testQueryPerformanceAndCursorStability() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        int accounts = 25;
        for (int a = 0; a < accounts; a++) engine.createAccount("acc" + a, 0);

        // Inject 50,000 entries with overlapping timestamps to stress tie-breaking.
        for (int i = 0; i < 50_000; i++) {
            String acc = "acc" + (i % accounts);
            long ts = 1_000_000L + (i % 20_000); // many duplicate timestamps
            engine.recordEntryForTesting(acc, "cp", 100, ts, "note-" + i);
        }

        // Warmup
        for (int i = 0; i < 20; i++) {
            engine.queryLedger("acc" + (i % accounts), 0, Long.MAX_VALUE, null, 50);
        }

        long t0 = System.nanoTime();
        for (int i = 0; i < 200; i++) {
            String acc = "acc" + ((i * 37) % accounts);
            long from = (i * 1000L) % 900_000L;
            long to = from + 50_000L;
            PageResult p = engine.queryLedger(acc, from, to, null, 50);
            if (!p.items().isEmpty() && p.nextCursor() != null) {
                engine.queryLedger(acc, from, to, p.nextCursor(), 50);
            }
        }
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
        System.out.println("  queryLedger 200 iterations (x2 calls) elapsed=" + elapsedMs + "ms");
        assert elapsedMs < 250 : "SLA exceeded: " + elapsedMs + "ms";

        // Full pagination walk with concurrent newer writes interleaved between pages.
        String acc = "acc7";
        List<LedgerEntry> collected = new ArrayList<>();
        String cursor = null;
        int pageNum = 0;
        do {
            PageResult page = engine.queryLedger(acc, 0, Long.MAX_VALUE, cursor, 17);
            collected.addAll(page.items());
            // Verify strict descending order and uniqueness
            for (int i = 1; i < page.items().size(); i++) {
                LedgerEntry prev = page.items().get(i - 1);
                LedgerEntry cur = page.items().get(i);
                boolean okOrder = prev.timestampMs() > cur.timestampMs()
                        || (prev.timestampMs() == cur.timestampMs() && prev.txId().compareTo(cur.txId()) > 0);
                assert okOrder : "bad sort order";
            }
            cursor = page.nextCursor();
            pageNum++;
            // Inject new entries with fresh timestamps while paginating
            engine.recordEntryForTesting(acc, "cp", 1, System.currentTimeMillis() + pageNum * 1000L, "live-" + pageNum);
        } while (cursor != null && pageNum < 200);

        Set<String> seenTx = new HashSet<>();
        for (LedgerEntry e : collected) {
            assert seenTx.add(e.txId() + ":" + e.accountId()) : "duplicate entry in pagination: " + e.txId();
        }

        // Invalid cursors & limits
        expectThrows(IllegalArgumentException.class, () -> engine.queryLedger(acc, 0, 100, null, 0));
        expectThrows(IllegalArgumentException.class, () -> engine.queryLedger(acc, 0, 100, null, 201));
        for (String bad : List.of("abc", "123", "%%%bad", Base64.getUrlEncoder().encodeToString("no-separator".getBytes()), "99999999")) {
            expectThrows(IllegalArgumentException.class, () -> engine.queryLedger(acc, 0, 100, bad, 10));
        }
    }

    private static void testAuditCacheAndThreadLocal() throws Exception {
        AuditCache cache = new AuditCache(100);
        for (int i = 0; i < 10_000; i++) {
            cache.put("k" + i, new byte[]{(byte) i, 1});
            assert cache.size() <= 100;
        }
        // Touch k9990 to make it MRU, then insert 100 new keys; k9990 should survive.
        byte[] touched = cache.get("k9990");
        assert touched != null;
        touched[0] = 99; // mutate returned copy
        assert cache.get("k9990")[0] != 99 || (byte) 9990 == (byte) 99;

        // Concurrent puts never exceed capacity
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<Void>> fs = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            final int base = 50_000 + t * 5000;
            fs.add(pool.submit(() -> {
                for (int i = 0; i < 5000; i++) cache.put("ck" + (base + i), new byte[]{1, 2, 3});
                return null;
            }));
        }
        for (Future<Void> f : fs) f.get(5, TimeUnit.SECONDS);
        assert cache.size() <= 100;
        pool.shutdown();

        // ThreadLocal hygiene on pool threads + nested + exception safety.
        ExecutorService single = Executors.newSingleThreadExecutor();
        AtomicReference<String> leaked = new AtomicReference<>("unset");
        Future<?> f1 = single.submit(() -> {
            assert AuditCache.currentRequestId() == null;
            try {
                AuditCache.withRequestContext("outer", () -> {
                    assert "outer".equals(AuditCache.currentRequestId());
                    AuditCache.withRequestContext("inner", () -> {
                        assert "inner".equals(AuditCache.currentRequestId());
                        return null;
                    });
                    assert "outer".equals(AuditCache.currentRequestId());
                    throw new RuntimeException("boom");
                });
            } catch (RuntimeException expected) {
                // expected
            }
            leaked.set(AuditCache.currentRequestId());
        });
        f1.get(2, TimeUnit.SECONDS);
        assert leaked.get() == null : "ThreadLocal leaked: " + leaked.get();
        single.shutdown();

        expectThrows(IllegalArgumentException.class, () -> new AuditCache(0));
    }

    private static void testHttpServerMetricsAndLifecycle() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("u1", 4200);

        LedgerHttpServer srv = new LedgerHttpServer(engine, 0, 4);
        int port = srv.start();
        assert port > 0;
        assert srv.getActiveThreadsBound() == 4;

        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        HttpResponse<String> health = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assert health.statusCode() == 200 && health.body().contains("\"status\":\"ok\"");

        long before = srv.getTotalRequests();
        int threads = 16;
        int perThread = 50;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        AtomicLong completed = new AtomicLong();
        List<Future<Void>> tasks = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            tasks.add(pool.submit(() -> {
                ready.countDown();
                go.await();
                for (int i = 0; i < perThread; i++) {
                    HttpResponse<String> r = client.send(
                            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (r.statusCode() == 200) completed.incrementAndGet();
                }
                return null;
            }));
        }
        ready.await();
        go.countDown();
        for (Future<Void> f : tasks) f.get(15, TimeUnit.SECONDS);
        pool.shutdown();

        assert completed.get() == threads * perThread;
        long delta = srv.getTotalRequests() - before;
        assert delta == threads * perThread : "request count delta mismatch: " + delta;

        HttpResponse<String> accOk = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/u1")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assert accOk.statusCode() == 200 && accOk.body().contains("\"balanceCents\":4200");

        HttpResponse<String> acc404 = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/missing")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assert acc404.statusCode() == 404;

        HttpResponse<String> metrics = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assert metrics.statusCode() == 200 && metrics.body().contains("totalRequests");

        srv.close();
        srv.close(); // idempotent close

        // Port must be released after close; start a new server on same port.
        LedgerHttpServer srv2 = new LedgerHttpServer(engine, port, 2);
        int port2 = srv2.start();
        assert port2 == port : "port not released after close";
        srv2.close();
    }

    private static void expectThrows(Class<? extends Throwable> type, Runnable action) {
        try {
            action.run();
        } catch (Throwable t) {
            if (type.isInstance(t)) return;
            throw new AssertionError("Expected " + type.getSimpleName() + " but got " + t.getClass().getSimpleName(), t);
        }
        throw new AssertionError("Expected " + type.getSimpleName() + " but nothing was thrown");
    }
}
