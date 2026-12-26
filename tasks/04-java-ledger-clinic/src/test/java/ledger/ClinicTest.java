package ledger;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Additive stress / regression suite (does not modify SmokeTest).
 * Run: java -ea -cp build ledger.ClinicTest
 */
public class ClinicTest {
    public static void main(String[] args) throws Exception {
        testDeadlockFreeConcurrentTransfers();
        testBatchAtomicityAndIdempotency();
        testChainedBatch();
        testQueryPerformanceAndStableCursor();
        testAuditCacheLruAndContext();
        testHttpBoundsAndCounting();
        System.out.println("CLINIC_OK: all 6 hardening tests passed");
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    private static void testDeadlockFreeConcurrentTransfers() throws Exception {
        LedgerEngine engine = new LedgerEngine(256);
        engine.createAccount("A", 1_000_000);
        engine.createAccount("B", 1_000_000);
        engine.createAccount("C", 1_000_000);
        long initialTotal = 3_000_000;
        int threads = 16;
        int opsPerThread = 400;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger successes = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final int id = t;
            futures.add(pool.submit(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                ThreadLocalRandom rnd = ThreadLocalRandom.current();
                for (int i = 0; i < opsPerThread; i++) {
                    String from;
                    String to;
                    switch ((id + i) % 4) {
                        case 0 -> { from = "A"; to = "B"; }
                        case 1 -> { from = "B"; to = "A"; }
                        case 2 -> { from = "B"; to = "C"; }
                        default -> { from = "C"; to = "A"; }
                    }
                    try {
                        engine.transfer(from, to, rnd.nextInt(1, 50), "stress");
                        successes.incrementAndGet();
                    } catch (LedgerException expectedInsufficient) {
                        // allowed
                    }
                }
            }));
        }
        long t0 = System.nanoTime();
        start.countDown();
        pool.shutdown();
        check(pool.awaitTermination(20, TimeUnit.SECONDS), "transfers deadlocked or too slow");
        for (Future<?> f : futures) f.get();
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
        check(elapsedMs < 15_000, "transfers took too long: " + elapsedMs);
        check(engine.getTotalSystemBalance() == initialTotal, "total not conserved");
        check(engine.getBalance("A") >= 0 && engine.getBalance("B") >= 0 && engine.getBalance("C") >= 0,
                "negative balance");
        // entries: 2 per successful transfer
        int entryCount = 0;
        for (String acc : List.of("A", "B", "C")) {
            String cursor = null;
            do {
                PageResult p = engine.queryLedger(acc, 0, Long.MAX_VALUE, cursor, 200);
                entryCount += p.items().size();
                cursor = p.nextCursor();
            } while (cursor != null);
        }
        check(entryCount == successes.get() * 2, "entry count mismatch: " + entryCount + " vs " + successes.get() * 2);
        // invalid transfers must not mutate
        long before = engine.getTotalSystemBalance();
        for (Runnable bad : List.<Runnable>of(
                () -> engine.transfer("A", "A", 10, "self"),
                () -> engine.transfer("A", "B", 0, "zero"),
                () -> engine.transfer("A", "B", -5, "neg"),
                () -> engine.transfer(null, "B", 5, "null"),
                () -> engine.transfer("A", "ghost", 5, "ghost"),
                () -> engine.transfer("A", "B", Long.MAX_VALUE, "too big"))) {
            try {
                bad.run();
                throw new AssertionError("invalid transfer accepted");
            } catch (IllegalArgumentException | LedgerException expected) {
                // ok
            }
        }
        check(engine.getTotalSystemBalance() == before, "invalid transfer mutated balances");
    }

    private static void testBatchAtomicityAndIdempotency() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("a", 1_000);
        engine.createAccount("b", 1_000);
        engine.createAccount("c", 10);
        List<TransferInstruction> batch = List.of(
                new TransferInstruction("a", "b", 100, "1"),
                new TransferInstruction("b", "c", 100, "2"),
                new TransferInstruction("a", "c", 100, "3"),
                new TransferInstruction("c", "b", 100, "4"),
                new TransferInstruction("c", "a", 10_000, "5-insufficient"));
        try {
            engine.applySettlementBatch("batch-x", batch);
            throw new AssertionError("batch should fail");
        } catch (LedgerException expected) {
            // ok
        }
        check(engine.getBalance("a") == 1_000 && engine.getBalance("b") == 1_000 && engine.getBalance("c") == 10,
                "failed batch left side effects");
        PageResult p = engine.queryLedger("a", 0, Long.MAX_VALUE, null, 200);
        check(p.items().isEmpty(), "failed batch wrote entries");
        // failed batchId not poisoned: top up and retry succeeds
        engine.createAccount("c", 100_000);
        List<String> ids = engine.applySettlementBatch("batch-x", batch);
        check(ids.size() == 5, "retry batch size");
        long a = engine.getBalance("a"), b = engine.getBalance("b"), c = engine.getBalance("c");
        check(a == 1_000 - 100 - 100 + 10_000, "a wrong: " + a);
        check(b == 1_000 + 100 - 100 + 100, "b wrong: " + b);
        check(c == 100_000 + 100 + 100 - 100 - 10_000, "c wrong: " + c);
        // idempotent replay (sequential + concurrent)
        List<String> again = engine.applySettlementBatch("batch-x", batch);
        check(again.equals(ids), "replay returned different txIds");
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<List<String>>> fs = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            fs.add(pool.submit(() -> engine.applySettlementBatch("batch-x", batch)));
        }
        for (Future<List<String>> f : fs) check(f.get().equals(ids), "concurrent replay mismatch");
        pool.shutdown();
        check(engine.getBalance("a") == a && engine.getBalance("b") == b && engine.getBalance("c") == c,
                "replay double-applied");
        // concurrent first-time submission of the same batchId
        LedgerEngine e2 = new LedgerEngine(64);
        e2.createAccount("x", 10_000);
        e2.createAccount("y", 0);
        List<TransferInstruction> b2 = List.of(new TransferInstruction("x", "y", 100, "once"));
        ExecutorService pool2 = Executors.newFixedThreadPool(8);
        List<Future<List<String>>> fs2 = new ArrayList<>();
        for (int i = 0; i < 8; i++) fs2.add(pool2.submit(() -> e2.applySettlementBatch("first", b2)));
        Set<String> distinct = new HashSet<>();
        for (Future<List<String>> f : fs2) distinct.addAll(f.get());
        pool2.shutdown();
        check(distinct.size() == 1, "concurrent first submission created multiple txIds");
        check(e2.getBalance("x") == 9_900 && e2.getBalance("y") == 100, "concurrent batch double-applied");
        try {
            engine.applySettlementBatch("  ", List.of());
            throw new AssertionError("blank batchId accepted");
        } catch (IllegalArgumentException expected) {
            // ok
        }
    }

    private static void testChainedBatch() {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("A", 100);
        engine.createAccount("B", 0);
        engine.createAccount("C", 0);
        List<String> ids = engine.applySettlementBatch("chain", List.of(
                new TransferInstruction("A", "B", 100, "1"),
                new TransferInstruction("B", "C", 100, "2")));
        check(ids.size() == 2, "chain size");
        check(engine.getBalance("A") == 0 && engine.getBalance("B") == 0 && engine.getBalance("C") == 100,
                "chained batch balances wrong");
    }

    private static void testQueryPerformanceAndStableCursor() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        // 50 accounts x 1000 entries = 50,000 entries
        for (int a = 0; a < 50; a++) {
            String acc = "acct-" + a;
            for (int i = 0; i < 1000; i++) {
                engine.recordEntryForTesting(acc, "cp", i - 500, 1_000_000L + i * 10L, "n" + i);
            }
        }
        Random rnd = new Random(42);
        long t0 = System.nanoTime();
        for (int q = 0; q < 200; q++) {
            String acc = "acct-" + rnd.nextInt(50);
            long from = 1_000_000L + rnd.nextInt(500) * 10L;
            long to = from + 3000;
            PageResult p = engine.queryLedger(acc, from, to, null, 50);
            check(!p.items().isEmpty(), "expected results");
        }
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
        check(elapsedMs < 250, "query SLA violated: " + elapsedMs + "ms for 200 queries");

        // deterministic ordering + full pagination coverage
        String acc = "acct-7";
        List<LedgerEntry> all = new ArrayList<>();
        String cursor = null;
        do {
            PageResult p = engine.queryLedger(acc, 0, Long.MAX_VALUE, cursor, 37);
            all.addAll(p.items());
            cursor = p.nextCursor();
        } while (cursor != null);
        check(all.size() == 1000, "pagination lost entries: " + all.size());
        for (int i = 1; i < all.size(); i++) {
            LedgerEntry prev = all.get(i - 1), cur = all.get(i);
            boolean ok = prev.timestampMs() > cur.timestampMs()
                    || (prev.timestampMs() == cur.timestampMs()
                        && prev.txId().compareTo(cur.txId()) > 0);
            check(ok, "ordering violated at " + i);
        }
        Set<String> txIds = new HashSet<>();
        for (LedgerEntry e : all) check(txIds.add(e.txId()), "duplicate entry in pagination");

        // stable cursor under concurrent newer writes
        LedgerEngine e2 = new LedgerEngine(64);
        for (int i = 0; i < 100; i++) {
            e2.recordEntryForTesting("live", "cp", 1, 1000L + i, "old" + i);
        }
        PageResult first = e2.queryLedger("live", 0, Long.MAX_VALUE, null, 10);
        check(first.items().size() == 10 && first.nextCursor() != null, "first page");
        // write newer-timestamp entries between pages
        for (int i = 0; i < 20; i++) {
            e2.recordEntryForTesting("live", "cp", 1, 9000L + i, "new" + i);
        }
        List<LedgerEntry> rest = new ArrayList<>();
        String c = first.nextCursor();
        while (c != null) {
            PageResult p = e2.queryLedger("live", 0, Long.MAX_VALUE, c, 10);
            rest.addAll(p.items());
            c = p.nextCursor();
        }
        check(rest.size() == 90, "stable cursor lost/duplicated old entries: " + rest.size());
        for (LedgerEntry e : rest) check(e.timestampMs() < 9000L, "new writes leaked into old pages");

        // invalid inputs
        for (Runnable bad : List.<Runnable>of(
                () -> engine.queryLedger(acc, 0, 1, "not-a-cursor", 10),
                () -> engine.queryLedger(acc, 0, 1, ":tx-1", 10),
                () -> engine.queryLedger(acc, 0, 1, "12:", 10),
                () -> engine.queryLedger(acc, 0, 1, null, 0),
                () -> engine.queryLedger(acc, 0, 1, null, 201))) {
            try {
                bad.run();
                throw new AssertionError("invalid query accepted");
            } catch (IllegalArgumentException expected) {
                // ok
            }
        }
        // empty account / empty range
        check(engine.queryLedger("ghost", 0, Long.MAX_VALUE, null, 10).items().isEmpty(), "ghost account");
        PageResult empty = engine.queryLedger(acc, Long.MAX_VALUE - 1, Long.MAX_VALUE, null, 10);
        check(empty.items().isEmpty() && empty.nextCursor() == null, "empty range");
    }

    private static void testAuditCacheLruAndContext() throws Exception {
        AuditCache cache = new AuditCache(3);
        cache.put("k1", new byte[]{1});
        cache.put("k2", new byte[]{2});
        cache.put("k3", new byte[]{3});
        check(cache.get("k1") != null, "k1 should exist"); // refresh k1 recency
        cache.put("k4", new byte[]{4}); // evicts k2 (LRU)
        check(cache.size() == 3, "capacity exceeded");
        check(cache.get("k2") == null, "LRU evicted wrong key");
        check(cache.get("k1") != null && cache.get("k3") != null && cache.get("k4") != null, "wrong survivors");
        // defensive copies
        byte[] v = cache.get("k1");
        v[0] = 99;
        check(cache.get("k1")[0] == 1, "get aliases internal state");
        byte[] in = {7};
        cache.put("k5", in);
        in[0] = 99;
        check(cache.get("k5")[0] == 7, "put aliases caller array");

        // concurrent bounded size
        AuditCache shared = new AuditCache(50);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<?>> fs = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            final int id = t;
            fs.add(pool.submit(() -> {
                for (int i = 0; i < 2000; i++) {
                    shared.put("k" + id + "-" + i, new byte[]{(byte) i});
                    shared.get("k" + id + "-" + (i / 2));
                    check(shared.size() <= 50, "concurrent capacity exceeded");
                }
            }));
        }
        for (Future<?> f : fs) f.get();
        pool.shutdown();

        // ThreadLocal cleanup: normal, exception, nested, pooled reuse
        check(AuditCache.currentRequestId() == null, "unexpected ambient context");
        String r = AuditCache.withRequestContext("req-1", () -> {
            check("req-1".equals(AuditCache.currentRequestId()), "context not set");
            return AuditCache.withRequestContext("req-2", AuditCache::currentRequestId);
        });
        check("req-2".equals(r), "nested context");
        check(AuditCache.currentRequestId() == null, "context leaked after normal exit");
        try {
            AuditCache.withRequestContext("req-boom", () -> {
                throw new IllegalStateException("boom");
            });
        } catch (IllegalStateException expected) {
            // ok
        }
        check(AuditCache.currentRequestId() == null, "context leaked after exception");
        ExecutorService single = Executors.newFixedThreadPool(1);
        single.submit(() -> AuditCache.withRequestContext("pooled", () -> null)).get();
        String next = single.submit(AuditCache::currentRequestId).get();
        check(next == null, "ThreadLocal leaked across pooled tasks: " + next);
        single.shutdown();
    }

    private static void testHttpBoundsAndCounting() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("u1", 4_200);
        int bound = 4;
        int port;
        LedgerHttpServer srv = new LedgerHttpServer(engine, 0, bound);
        port = srv.start();
        check(srv.getActiveThreadsBound() == bound, "thread bound mismatch");
        HttpClient client = HttpClient.newHttpClient();
        int n = 200;
        long before = srv.getTotalRequests();
        ExecutorService pool = Executors.newFixedThreadPool(16);
        List<Future<Integer>> fs = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            fs.add(pool.submit(() -> client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode()));
        }
        for (Future<Integer> f : fs) check(f.get() == 200, "health not 200");
        pool.shutdown();
        long after = srv.getTotalRequests();
        check(after - before == n, "request count lost: " + (after - before) + " != " + n);
        HttpResponse<String> metrics = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        check(metrics.statusCode() == 200 && metrics.body().contains("\"totalRequests\":" + (after + 1)),
                "metrics body: " + metrics.body());
        HttpResponse<String> missing = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/ghost")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        check(missing.statusCode() == 404, "ghost account should 404");
        srv.close();
        srv.close(); // idempotent
        // port released (allow TIME_WAIT reuse)
        try (ServerSocket probe = new ServerSocket()) {
            probe.setReuseAddress(true);
            probe.bind(new java.net.InetSocketAddress("127.0.0.1", port));
            check(probe.getLocalPort() == port, "port not released");
        }
    }
}