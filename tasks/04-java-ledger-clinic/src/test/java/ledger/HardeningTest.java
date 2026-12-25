package ledger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class HardeningTest {
    public static void main(String[] args) throws Exception {
        testDeadlockAndConservation();
        testBatchAtomicAndIdempotent();
        testCursorStableAndPerformance();
        testAuditCacheLruAndThreadLocal();
        testHttpServer();
        System.out.println("HARDENING_OK: all tests passed");
    }

    static void testDeadlockAndConservation() throws Exception {
        LedgerEngine e = new LedgerEngine(256);
        e.createAccount("A", 10_000);
        e.createAccount("B", 10_000);
        e.createAccount("C", 10_000);
        long total = e.getTotalSystemBalance();
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> fs = new ArrayList<>();
        for (int t = 0; t < 16; t++) {
            final int id = t;
            fs.add(pool.submit(() -> {
                try { start.await(); } catch (InterruptedException ignored) {}
                for (int i = 0; i < 150; i++) {
                    try {
                        if ((id + i) % 3 == 0) e.transfer("A", "B", 3, "ab");
                        else if ((id + i) % 3 == 1) e.transfer("B", "C", 2, "bc");
                        else e.transfer("C", "A", 1, "ca");
                    } catch (LedgerException ignored) {}
                    if ((i & 31) == 0) {
                        assert e.getTotalSystemBalance() == total : "total changed";
                    }
                }
            }));
        }
        start.countDown();
        for (Future<?> f : fs) f.get(10, TimeUnit.SECONDS);
        pool.shutdownNow();
        assert e.getTotalSystemBalance() == total : "final total mismatch";
        assert e.getBalance("A") >= 0 && e.getBalance("B") >= 0 && e.getBalance("C") >= 0;
    }

    static void testBatchAtomicAndIdempotent() throws Exception {
        LedgerEngine e = new LedgerEngine(64);
        e.createAccount("a", 1000);
        e.createAccount("b", 0);
        e.createAccount("c", 0);
        // chain with zero initial balance
        List<String> ids = e.applySettlementBatch("b1", List.of(
                new TransferInstruction("a", "b", 100, "1"),
                new TransferInstruction("b", "c", 100, "2")
        ));
        assert ids.size() == 2;
        assert e.getBalance("a") == 900 && e.getBalance("b") == 0 && e.getBalance("c") == 100;
        // idempotent replay returns same ids and no double apply
        List<String> again = e.applySettlementBatch("b1", List.of(
                new TransferInstruction("a", "b", 999, "different")
        ));
        assert again.equals(ids);
        assert e.getBalance("a") == 900;
        // failed batch rolls back earlier instruction and does not poison batchId
        try {
            e.applySettlementBatch("b2", List.of(
                    new TransferInstruction("a", "b", 100, "ok"),
                    new TransferInstruction("a", "c", 100_000, "fail")
            ));
            throw new AssertionError("expected failure");
        } catch (LedgerException expected) {}
        assert e.getBalance("a") == 900 && e.getBalance("b") == 0 && e.getBalance("c") == 100;
        e.createAccount("d", 500);
        List<String> retry = e.applySettlementBatch("b2", List.of(
                new TransferInstruction("a", "d", 50, "retry")
        ));
        assert retry.size() == 1;
        assert e.getBalance("a") == 850 && e.getBalance("d") == 550;
        // concurrent same batchId
        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch latch = new CountDownLatch(1);
        List<Future<List<String>>> fs = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            fs.add(pool.submit(() -> {
                latch.await();
                return e.applySettlementBatch("b-concurrent", List.of(
                        new TransferInstruction("a", "d", 10, "x")
                ));
            }));
        }
        latch.countDown();
        Set<List<String>> results = new HashSet<>();
        for (Future<List<String>> f : fs) results.add(f.get(5, TimeUnit.SECONDS));
        pool.shutdownNow();
        assert results.size() == 1;
        assert e.getBalance("a") == 840 && e.getBalance("d") == 560;
        // invalid batch params
        try { e.applySettlementBatch("   ", List.of()); throw new AssertionError(); } catch (IllegalArgumentException ok) {}
        try { e.applySettlementBatch("x", List.of(new TransferInstruction("a", "a", 1, ""))); throw new AssertionError(); } catch (IllegalArgumentException ok) {}
    }

    static void testCursorStableAndPerformance() {
        LedgerEngine e = new LedgerEngine(64);
        e.createAccount("acc", 0);
        for (int i = 0; i < 10; i++) {
            e.recordEntryForTesting("acc", "cp", i, 1000 + i * 10, "n" + i);
        }
        PageResult p1 = e.queryLedger("acc", 0, 100000, null, 3);
        assert p1.items().size() == 3 && p1.nextCursor() != null;
        assert p1.items().get(0).timestampMs() == 1090;
        PageResult p2 = e.queryLedger("acc", 0, 100000, p1.nextCursor(), 3);
        assert p2.items().size() == 3 && p2.items().get(0).timestampMs() == 1060;
        // add new entry while paginating
        e.recordEntryForTesting("acc", "cp", 1, 99999, "new");
        PageResult p3 = e.queryLedger("acc", 0, 100000, p2.nextCursor(), 10);
        assert p3.items().size() == 4 : "p3 size=" + p3.items().size();
        assert p3.items().stream().noneMatch(x -> x.timestampMs() == 99999);
        assert p3.nextCursor() == null;
        try { e.queryLedger("acc", 0, 100000, "bad-cursor", 10); throw new AssertionError(); } catch (IllegalArgumentException ok) {}
        try { e.queryLedger("acc", 0, 100000, null, 0); throw new AssertionError(); } catch (IllegalArgumentException ok) {}
        try { e.queryLedger("acc", 0, 100000, null, 201); throw new AssertionError(); } catch (IllegalArgumentException ok) {}

        // performance: 50,000 entries, 200 random account range queries < 250ms
        LedgerEngine perf = new LedgerEngine(64);
        int accounts = 100;
        for (int a = 0; a < accounts; a++) perf.createAccount("a" + a, 0);
        for (int i = 0; i < 50_000; i++) {
            perf.recordEntryForTesting("a" + (i % accounts), "cp", i, i, "n");
        }
        java.util.Random rnd = new java.util.Random(42);
        long t0 = System.nanoTime();
        for (int q = 0; q < 200; q++) {
            String acc = "a" + rnd.nextInt(accounts);
            long from = rnd.nextInt(40_000);
            long to = from + rnd.nextInt(10_000);
            PageResult r = perf.queryLedger(acc, from, to, null, 50);
            assert r.items().size() <= 50;
        }
        long ms = (System.nanoTime() - t0) / 1_000_000;
        System.out.println("query perf 200 queries over 50k entries: " + ms + " ms");
        assert ms < 250 : "query SLA violated: " + ms + "ms";
    }

    static void testAuditCacheLruAndThreadLocal() {
        AuditCache c = new AuditCache(3);
        c.put("a", new byte[]{1});
        c.put("b", new byte[]{2});
        c.put("c", new byte[]{3});
        c.get("a"); // a most recently used -> b evicted next
        c.put("d", new byte[]{4});
        assert c.size() == 3;
        assert c.get("a") != null && c.get("c") != null && c.get("d") != null;
        assert c.get("b") == null;
        byte[] got = c.get("a");
        got[0] = 9;
        assert c.get("a")[0] == 1;

        assert AuditCache.currentRequestId() == null;
        String v = AuditCache.withRequestContext("req-1", () -> AuditCache.currentRequestId());
        assert "req-1".equals(v);
        assert AuditCache.currentRequestId() == null;
        try {
            AuditCache.withRequestContext("req-2", () -> { throw new RuntimeException("boom"); });
        } catch (RuntimeException expected) {}
        assert AuditCache.currentRequestId() == null;
        String nested = AuditCache.withRequestContext("outer", () ->
                AuditCache.withRequestContext("inner", () -> AuditCache.currentRequestId())
                        + ":" + AuditCache.currentRequestId());
        assert "inner:outer".equals(nested);
        assert AuditCache.currentRequestId() == null;
        // repeated pooled-thread leak check
        ExecutorService pool = Executors.newFixedThreadPool(4);
        List<Future<String>> fs = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            final int id = i;
            fs.add(pool.submit(() -> {
                AuditCache.withRequestContext("id" + id, () -> null);
                return AuditCache.currentRequestId();
            }));
        }
        for (Future<String> f : fs) {
            try { assert f.get(2, TimeUnit.SECONDS) == null; } catch (Exception ex) { throw new RuntimeException(ex); }
        }
        pool.shutdownNow();
    }

    static void testHttpServer() throws Exception {
        LedgerEngine e = new LedgerEngine(32);
        e.createAccount("u1", 4200);
        LedgerHttpServer srv = new LedgerHttpServer(e, 0, 4);
        int port = srv.start();
        assert srv.getActiveThreadsBound() == 4;
        HttpClient client = HttpClient.newHttpClient();
        int n = 80;
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger ok = new AtomicInteger();
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            fs.add(pool.submit(() -> {
                try {
                    latch.await();
                    HttpResponse<String> r = client.send(
                            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (r.statusCode() == 200 && r.body().contains("ok")) ok.incrementAndGet();
                } catch (Exception ex) {
                    throw new RuntimeException(ex);
                }
            }));
        }
        long before = srv.getTotalRequests();
        latch.countDown();
        for (Future<?> f : fs) f.get(10, TimeUnit.SECONDS);
        pool.shutdownNow();
        assert ok.get() == n;
        assert srv.getTotalRequests() - before == n : "delta=" + (srv.getTotalRequests() - before);
        HttpResponse<String> metrics = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assert metrics.statusCode() == 200 && metrics.body().contains("totalRequests");
        HttpResponse<String> acc = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/u1")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assert acc.statusCode() == 200 && acc.body().contains("4200");
        HttpResponse<String> missing = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/none")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assert missing.statusCode() == 404;
        srv.close();
        srv.close();
        // port should be released
        try {
            LedgerHttpServer srv2 = new LedgerHttpServer(e, port, 2);
            srv2.start();
            srv2.close();
        } catch (Exception ex) {
            throw new AssertionError("port not released", ex);
        }
    }
}
