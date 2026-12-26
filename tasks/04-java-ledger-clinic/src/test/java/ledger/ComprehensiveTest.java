package ledger;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ComprehensiveTest {
    public static void main(String[] args) throws Exception {
        testTransferValidationAndOverflow();
        testDeadlockFreeBidirectionalAndRingTransfers();
        testSettlementBatchAtomicityChainingAndIdempotency();
        testSettlementBatchConcurrentReplayAndFailureRetry();
        testSettlementBatchEdgeCases();
        testQueryLedgerOrderingCursorStabilityAndBoundaries();
        testQueryLedger50kPerformanceSlaCold();
        testAuditCacheLruDefensiveCopyAndConcurrency();
        testThreadLocalContextHygieneAndNesting();
        testHttpServerConcurrencyMetricsEscapingAndShutdown();
        System.out.println("COMPREHENSIVE_OK: all 10 test suites passed");
    }

    private static void assertThrows(Class<? extends Throwable> expected, Runnable action, String msg) {
        try {
            action.run();
        } catch (Throwable t) {
            if (expected.isInstance(t)) {
                return;
            }
            throw new AssertionError(msg + " — expected " + expected.getSimpleName() + " but got " + t, t);
        }
        throw new AssertionError(msg + " — expected " + expected.getSimpleName() + " but nothing was thrown");
    }

    private static void testTransferValidationAndOverflow() {
        LedgerEngine engine = new LedgerEngine(16);
        assertThrows(IllegalArgumentException.class, () -> new LedgerEngine(0), "maxAuditEntries=0");
        assertThrows(IllegalArgumentException.class, () -> engine.createAccount(" ", 10), "blank account");
        assertThrows(IllegalArgumentException.class, () -> engine.createAccount("neg", -1), "negative initial balance");

        engine.createAccount("a", 100);
        engine.createAccount("b", 50);
        engine.createAccount("whale", Long.MAX_VALUE);

        assertThrows(IllegalArgumentException.class, () -> engine.transfer(null, "b", 1, "x"), "null from");
        assertThrows(IllegalArgumentException.class, () -> engine.transfer("a", null, 1, "x"), "null to");
        assertThrows(IllegalArgumentException.class, () -> engine.transfer("a", "a", 1, "x"), "self transfer");
        assertThrows(IllegalArgumentException.class, () -> engine.transfer("a", "b", 0, "x"), "zero amount");
        assertThrows(IllegalArgumentException.class, () -> engine.transfer("a", "b", -5, "x"), "negative amount");
        assertThrows(LedgerException.class, () -> engine.transfer("missing", "b", 1, "x"), "missing from");
        assertThrows(LedgerException.class, () -> engine.transfer("a", "missing", 1, "x"), "missing to");
        assertThrows(LedgerException.class, () -> engine.transfer("a", "b", 101, "x"), "insufficient balance");
        assertThrows(LedgerException.class, () -> engine.transfer("a", "whale", 1, "overflow"), "balance overflow");

        assert engine.getBalance("a") == 100 : "a unchanged";
        assert engine.getBalance("b") == 50 : "b unchanged";
        assert engine.getBalance("whale") == Long.MAX_VALUE : "whale unchanged";
        assert engine.queryLedger("a", 0, Long.MAX_VALUE, null, 10).items().isEmpty() : "no failed entries";

        // Test duplicate createAccount preserves lock safety and updates balance
        engine.createAccount("a", 200);
        assert engine.getBalance("a") == 200;

        String txId = engine.transfer("a", "b", 40, null);
        assert txId != null && !txId.isBlank();
        assert engine.getBalance("a") == 160;
        assert engine.getBalance("b") == 90;
        assert engine.queryLedger("a", 0, Long.MAX_VALUE, null, 10).items().get(0).note().isEmpty();
        assert engine.getAuditPayload(txId) != null;
    }

    private static void testDeadlockFreeBidirectionalAndRingTransfers() throws Exception {
        long startNs = System.nanoTime();
        LedgerEngine engine = new LedgerEngine(64);
        long initialPerAccount = 100_000L;
        engine.createAccount("A", initialPerAccount);
        engine.createAccount("B", initialPerAccount);
        engine.createAccount("C", initialPerAccount);
        long expectedTotal = initialPerAccount * 3;

        int threads = 16;
        int opsPerThread = 500;
        ExecutorService pool = Executors.newFixedThreadPool(threads + 1);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger failures = new AtomicInteger(0);
        AtomicInteger completed = new AtomicInteger(0);
        AtomicInteger snapshotViolations = new AtomicInteger(0);

        // Background observer continuously verifying linearizable total balance & non-negative accounts
        Future<?> observer = pool.submit(() -> {
            while (done.getCount() > 0) {
                long total = engine.getTotalSystemBalance();
                if (total != expectedTotal) {
                    snapshotViolations.incrementAndGet();
                }
                if (engine.getBalance("A") < 0 || engine.getBalance("B") < 0 || engine.getBalance("C") < 0) {
                    snapshotViolations.incrementAndGet();
                }
            }
        });

        String[][] pairs = {
                {"A", "B"}, {"B", "A"},
                {"B", "C"}, {"C", "B"},
                {"C", "A"}, {"A", "C"}
        };
        List<Future<?>> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final int tid = t;
            workers.add(pool.submit(() -> {
                Random rng = new Random(1000L + tid);
                try {
                    start.await();
                    for (int i = 0; i < opsPerThread; i++) {
                        String[] p = pairs[(tid + i) % pairs.length];
                        long amt = 1 + rng.nextInt(20);
                        engine.transfer(p[0], p[1], amt, "t" + tid + "-" + i);
                        completed.incrementAndGet();
                    }
                } catch (Throwable e) {
                    failures.incrementAndGet();
                    e.printStackTrace();
                } finally {
                    done.countDown();
                }
            }));
        }

        start.countDown();
        for (Future<?> f : workers) {
            f.get(15, TimeUnit.SECONDS);
        }
        observer.get(10, TimeUnit.SECONDS);
        pool.shutdownNow();

        assert failures.get() == 0 : "transfer failures: " + failures.get();
        assert completed.get() == threads * opsPerThread : "incomplete transfers: " + completed.get();
        assert snapshotViolations.get() == 0 : "snapshot violations: " + snapshotViolations.get();
        assert engine.getTotalSystemBalance() == expectedTotal : "final total mismatch";
        assert engine.getBalance("A") >= 0 && engine.getBalance("B") >= 0 && engine.getBalance("C") >= 0;
        assert engine.getAuditCacheSize() == 64 : "audit cache exceeded bound: " + engine.getAuditCacheSize();

        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        System.out.println("  [transfer-stress] " + completed.get() + " bidirectional/ring ops completed in " + elapsedMs + " ms");
    }

    private static void testSettlementBatchAtomicityChainingAndIdempotency() {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("a", 500);
        engine.createAccount("b", 0);
        engine.createAccount("c", 0);
        engine.createAccount("d", 10);

        // Chained transfer where b and c start at 0, plus circular back to a
        List<TransferInstruction> chain = List.of(
                new TransferInstruction("a", "b", 300, "hop1"),
                new TransferInstruction("b", "c", 300, "hop2"),
                new TransferInstruction("c", "a", 100, "hop3")
        );
        List<String> txIds1 = engine.applySettlementBatch("chain-1", chain);
        assert txIds1.size() == 3;
        assert engine.getBalance("a") == 300;
        assert engine.getBalance("b") == 0;
        assert engine.getBalance("c") == 200;

        // Idempotent replay returns exact same txIds without re-executing
        List<String> txIds2 = engine.applySettlementBatch("chain-1", chain);
        assert txIds1.equals(txIds2) : "replay txIds mismatch";
        assert engine.getBalance("a") == 300;
        assert engine.getBalance("b") == 0;
        assert engine.getBalance("c") == 200;
        assert engine.queryLedger("a", 0, Long.MAX_VALUE, null, 20).items().size() == 2 : "replay duplicated entries";

        // Replay with different payload for same already-committed batchId still returns original txIds
        List<String> txIds3 = engine.applySettlementBatch("chain-1", List.of(
                new TransferInstruction("a", "d", 100, "different")
        ));
        assert txIds1.equals(txIds3);
        assert engine.getBalance("d") == 10;

        // Partial failure at step 5 must roll back steps 1..4 completely and not poison batchId
        List<TransferInstruction> failingBatch = List.of(
                new TransferInstruction("a", "b", 50, "s1"),
                new TransferInstruction("a", "c", 50, "s2"),
                new TransferInstruction("b", "d", 20, "s3"),
                new TransferInstruction("c", "d", 20, "s4"),
                new TransferInstruction("d", "a", 1_000, "s5-insufficient")
        );
        int aEntriesBefore = engine.queryLedger("a", 0, Long.MAX_VALUE, null, 50).items().size();
        assertThrows(LedgerException.class,
                () -> engine.applySettlementBatch("batch-retry", failingBatch),
                "step 5 insufficient balance");
        assert engine.getBalance("a") == 300;
        assert engine.getBalance("b") == 0;
        assert engine.getBalance("c") == 200;
        assert engine.getBalance("d") == 10;
        assert engine.queryLedger("a", 0, Long.MAX_VALUE, null, 50).items().size() == aEntriesBefore;

        // Top up d and retry the exact same batchId -> must now succeed!
        engine.transfer("c", "d", 200, "topup"); // now c=0, d=210; wait need d=1000
        engine.createAccount("d", 1_000);
        engine.createAccount("a", 300);
        engine.createAccount("b", 0);
        engine.createAccount("c", 200);
        List<String> retriedIds = engine.applySettlementBatch("batch-retry", failingBatch);
        assert retriedIds.size() == 5;
        assert engine.getBalance("a") == 1_200;
        assert engine.getBalance("b") == 30;
        assert engine.getBalance("c") == 230;
        assert engine.getBalance("d") == 40;
    }

    private static void testSettlementBatchConcurrentReplayAndFailureRetry() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("x", 1_000);
        engine.createAccount("y", 0);

        List<TransferInstruction> ops = List.of(
                new TransferInstruction("x", "y", 400, "p1"),
                new TransferInstruction("x", "y", 300, "p2")
        );

        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<List<String>>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                return engine.applySettlementBatch("concurrent-batch-1", ops);
            }));
        }
        start.countDown();

        List<String> first = futures.get(0).get(10, TimeUnit.SECONDS);
        for (Future<List<String>> f : futures) {
            assert first.equals(f.get(10, TimeUnit.SECONDS)) : "concurrent replay returned different txIds";
        }
        assert engine.getBalance("x") == 300;
        assert engine.getBalance("y") == 700;
        assert engine.queryLedger("x", 0, Long.MAX_VALUE, null, 20).items().size() == 2;

        // Also hammer many distinct overlapping batches in opposite directions for deadlock freedom
        engine.createAccount("m1", 100_000);
        engine.createAccount("m2", 100_000);
        engine.createAccount("m3", 100_000);
        long total = engine.getTotalSystemBalance();
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            final int id = i;
            tasks.add(() -> {
                List<TransferInstruction> batch = (id % 2 == 0)
                        ? List.of(new TransferInstruction("m1", "m2", 10, "a"),
                                  new TransferInstruction("m2", "m3", 5, "b"))
                        : List.of(new TransferInstruction("m3", "m2", 5, "c"),
                                  new TransferInstruction("m2", "m1", 10, "d"));
                engine.applySettlementBatch("overlap-" + id, batch);
                return null;
            });
        }
        for (Future<Void> f : pool.invokeAll(tasks)) {
            try {
                f.get(10, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                throw new AssertionError("overlapping batch failed", e.getCause());
            }
        }
        pool.shutdownNow();
        assert engine.getTotalSystemBalance() == total;
    }

    private static void testSettlementBatchEdgeCases() {
        LedgerEngine engine = new LedgerEngine(32);
        engine.createAccount("a", 100);
        engine.createAccount("b", 100);
        engine.createAccount("w", Long.MAX_VALUE);

        assertThrows(IllegalArgumentException.class, () -> engine.applySettlementBatch(null, List.of()), "null batchId");
        assertThrows(IllegalArgumentException.class, () -> engine.applySettlementBatch("  ", List.of()), "blank batchId");
        assertThrows(IllegalArgumentException.class, () -> engine.applySettlementBatch("b0", null), "null list");
        assertThrows(IllegalArgumentException.class,
                () -> engine.applySettlementBatch("b1", Arrays.asList((TransferInstruction) null)),
                "null instruction");
        assertThrows(IllegalArgumentException.class,
                () -> engine.applySettlementBatch("b2", List.of(
                        new TransferInstruction("a", "b", 10, "ok"),
                        new TransferInstruction("a", "a", 10, "self"))),
                "self transfer in batch");
        assertThrows(IllegalArgumentException.class,
                () -> engine.applySettlementBatch("b3", List.of(
                        new TransferInstruction("a", "b", 10, "ok"),
                        new TransferInstruction("a", "b", 0, "zero"))),
                "zero amount in batch");
        assertThrows(LedgerException.class,
                () -> engine.applySettlementBatch("b4", List.of(
                        new TransferInstruction("a", "b", 10, "ok"),
                        new TransferInstruction("a", "nope", 10, "missing"))),
                "missing account in batch");
        assertThrows(LedgerException.class,
                () -> engine.applySettlementBatch("b5", List.of(
                        new TransferInstruction("a", "w", 10, "overflow"))),
                "overflow in batch");

        assert engine.getBalance("a") == 100;
        assert engine.getBalance("b") == 100;
        assert engine.getBalance("w") == Long.MAX_VALUE;

        // Empty batch commits cleanly and replays idempotently
        assert engine.applySettlementBatch("empty-1", List.of()).isEmpty();
        assert engine.applySettlementBatch("empty-1", List.of(
                new TransferInstruction("a", "b", 50, "ignored"))).isEmpty();
        assert engine.getBalance("a") == 100;
    }

    private static void testQueryLedgerOrderingCursorStabilityAndBoundaries() {
        LedgerEngine engine = new LedgerEngine(32);

        // Parameter validation even when account has no entries
        assertThrows(IllegalArgumentException.class, () -> engine.queryLedger("u", 0, 10, null, 0), "limit=0");
        assertThrows(IllegalArgumentException.class, () -> engine.queryLedger("u", 0, 10, null, 201), "limit=201");
        assertThrows(IllegalArgumentException.class, () -> engine.queryLedger("u", 0, 10, "0", 10), "legacy offset cursor");
        assertThrows(IllegalArgumentException.class, () -> engine.queryLedger("u", 0, 10, "not-valid!!!", 10), "bad cursor");
        assertThrows(IllegalArgumentException.class, () -> engine.queryLedger("u", 0, 10, "   ", 10), "whitespace cursor");
        assert engine.queryLedger("u", 100, 50, null, 10).items().isEmpty() : "inverted range";
        assert engine.queryLedger(null, 0, 100, null, 10).items().isEmpty() : "null account";

        // Insert entries including tied timestamps and negative/extreme timestamps
        List<String> expectedIds = new ArrayList<>();
        engine.recordEntryForTesting("u", "c", -1, 1000, "t1000-a");
        engine.recordEntryForTesting("u", "c", -2, 1000, "t1000-b");
        engine.recordEntryForTesting("u", "c", -3, 1000, "t1000-c");
        engine.recordEntryForTesting("u", "c", -4, 2000, "t2000-a");
        engine.recordEntryForTesting("u", "c", -5, 500, "t500-a");
        engine.recordEntryForTesting("u", "c", -6, 3000, "t3000-a");
        engine.recordEntryForTesting("u", "c", -7, Long.MIN_VALUE, "min");
        engine.recordEntryForTesting("u", "c", -8, Long.MAX_VALUE, "max");
        engine.recordEntryForTesting("other", "c", -9, 1000, "other-acc");

        PageResult full = engine.queryLedger("u", Long.MIN_VALUE, Long.MAX_VALUE, null, 200);
        assert full.nextCursor() == null;
        assert full.items().size() == 8;
        for (int i = 1; i < full.items().size(); i++) {
            LedgerEntry prev = full.items().get(i - 1);
            LedgerEntry curr = full.items().get(i);
            int cmp = Long.compare(prev.timestampMs(), curr.timestampMs());
            assert cmp > 0 || (cmp == 0 && prev.txId().compareTo(curr.txId()) > 0) : "sort order broken";
        }
        for (LedgerEntry e : full.items()) {
            expectedIds.add(e.txId());
        }

        // Test pagination with exact page size (no trailing empty page)
        PageResult exact = engine.queryLedger("u", 1000, 1000, null, 3);
        assert exact.items().size() == 3;
        assert exact.nextCursor() == null : "exact page should have null nextCursor";

        // Test cursor stability when NEW entries (both higher timestamp AND same timestamp newer txId) arrive mid-pagination
        PageResult p1 = engine.queryLedger("u", 500, 2000, null, 2);
        assert p1.items().size() == 2;
        assert p1.nextCursor() != null;

        // Inject newer timestamp + same-timestamp newer txId mid-stream
        engine.recordEntryForTesting("u", "c", 99, 2500, "concurrent-newer-ts");
        engine.recordEntryForTesting("u", "c", 98, 2000, "concurrent-same-ts-top");
        engine.recordEntryForTesting("u", "c", 97, 1000, "concurrent-same-ts-mid");

        List<String> collected = new ArrayList<>();
        p1.items().forEach(e -> collected.add(e.txId()));

        String cursor = p1.nextCursor();
        while (cursor != null) {
            PageResult next = engine.queryLedger("u", 500, 2000, cursor, 2);
            next.items().forEach(e -> collected.add(e.txId()));
            cursor = next.nextCursor();
        }

        // Expected strictly the original 5 entries in [500, 2000] with zero duplicates and zero omissions!
        List<String> originalInRange = full.items().stream()
                .filter(e -> e.timestampMs() >= 500 && e.timestampMs() <= 2000)
                .map(LedgerEntry::txId)
                .toList();
        assert collected.equals(originalInRange) : "cursor stability failed: got " + collected + " vs " + originalInRange;
    }

    private static void testQueryLedger50kPerformanceSlaCold() {
        LedgerEngine engine = new LedgerEngine(64);
        Random rng = new Random(42);
        int numAccounts = 100;
        int totalEntries = 50_000;
        long baseTs = 1_700_000_000_000L;

        for (int i = 0; i < totalEntries; i++) {
            String acc = "acct-" + rng.nextInt(numAccounts);
            long ts = baseTs + rng.nextInt(1_000_000);
            engine.recordEntryForTesting(acc, "cp", -rng.nextInt(1000), ts, "load-" + i);
        }

        // Cold run measurement of 200 random time-range paginated queries
        long startNs = System.nanoTime();
        int totalReturned = 0;
        for (int q = 0; q < 200; q++) {
            String acc = "acct-" + rng.nextInt(numAccounts);
            long from = baseTs + rng.nextInt(500_000);
            long to = from + rng.nextInt(500_000);
            PageResult page = engine.queryLedger(acc, from, to, null, 20);
            totalReturned += page.items().size();
            if (page.nextCursor() != null) {
                PageResult p2 = engine.queryLedger(acc, from, to, page.nextCursor(), 20);
                totalReturned += p2.items().size();
                Set<String> ids = new HashSet<>();
                page.items().forEach(e -> assertTrue(ids.add(e.txId()), "dup across pages"));
                p2.items().forEach(e -> assertTrue(ids.add(e.txId()), "dup across pages"));
            }
        }
        long elapsedNs = System.nanoTime() - startNs;
        double elapsedMs = elapsedNs / 1_000_000.0;
        System.out.printf("  [query-sla] 50k entries, 200+ queries returned %d rows in %.2f ms (SLA < 250 ms)%n",
                totalReturned, elapsedMs);
        assert elapsedMs < 250.0 : "SLA exceeded: " + elapsedMs + " ms";
    }

    private static void assertTrue(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }

    private static void testAuditCacheLruDefensiveCopyAndConcurrency() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new AuditCache(0), "maxEntries=0");
        assertThrows(IllegalArgumentException.class, () -> new AuditCache(-5), "maxEntries=-5");

        AuditCache cache = new AuditCache(3);
        assert cache.getMaxEntries() == 3;
        cache.put("k1", new byte[]{1});
        cache.put("k2", new byte[]{2});
        cache.put("k3", new byte[]{3});
        assert cache.size() == 3;

        // Access k1 -> LRU order is now k2 (oldest), k3, k1 (newest)
        assert Arrays.equals(cache.get("k1"), new byte[]{1});
        // Update k2 -> LRU order is now k3 (oldest), k1, k2 (newest)
        cache.put("k2", new byte[]{20});
        // Insert k4 -> k3 must be evicted!
        cache.put("k4", new byte[]{4});
        assert cache.size() == 3;
        assert cache.get("k3") == null : "k3 should have been evicted";
        assert Arrays.equals(cache.get("k1"), new byte[]{1});
        assert Arrays.equals(cache.get("k2"), new byte[]{20});
        assert Arrays.equals(cache.get("k4"), new byte[]{4});

        // Defensive copy check
        byte[] src = new byte[]{7, 8, 9};
        cache.put("d", src);
        src[0] = 99;
        byte[] got = cache.get("d");
        assert Arrays.equals(got, new byte[]{7, 8, 9}) : "input mutation leaked into cache";
        got[1] = 88;
        assert Arrays.equals(cache.get("d"), new byte[]{7, 8, 9}) : "output mutation leaked into cache";
        assert cache.get(null) == null;

        // Concurrent bound check
        AuditCache shared = new AuditCache(50);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            final int tid = t;
            tasks.add(() -> {
                for (int i = 0; i < 1_000; i++) {
                    String key = "k-" + tid + "-" + i;
                    shared.put(key, new byte[]{(byte) i});
                    assert shared.size() <= 50 : "size exceeded bound: " + shared.size();
                    shared.get("k-" + tid + "-" + (i / 2));
                }
                return null;
            });
        }
        for (Future<Void> f : pool.invokeAll(tasks)) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdownNow();
        assert shared.size() == 50 : "expected full bounded cache, got " + shared.size();
    }

    private static void testThreadLocalContextHygieneAndNesting() throws Exception {
        assert AuditCache.currentRequestId() == null;

        String res = AuditCache.withRequestContext("outer", () -> {
            assert "outer".equals(AuditCache.currentRequestId());
            String inner = AuditCache.withRequestContext("inner", () -> {
                assert "inner".equals(AuditCache.currentRequestId());
                return "ok-inner";
            });
            assert "ok-inner".equals(inner);
            assert "outer".equals(AuditCache.currentRequestId()) : "outer not restored after inner";
            assertThrows(IllegalStateException.class, () -> AuditCache.withRequestContext("boom", () -> {
                assert "boom".equals(AuditCache.currentRequestId());
                throw new IllegalStateException("fail");
            }), "inner throw");
            assert "outer".equals(AuditCache.currentRequestId()) : "outer not restored after exception";
            return "ok-outer";
        });
        assert "ok-outer".equals(res);
        assert AuditCache.currentRequestId() == null : "context leaked after normal return";

        // Verify null requestId temporarily clears outer context and restores it
        AuditCache.withRequestContext("outer2", () -> {
            AuditCache.withRequestContext(null, () -> {
                assert AuditCache.currentRequestId() == null;
                return null;
            });
            assert "outer2".equals(AuditCache.currentRequestId());
            return null;
        });
        assert AuditCache.currentRequestId() == null;

        // Verify single-thread pool reuse never leaks across tasks
        ExecutorService single = Executors.newSingleThreadExecutor();
        single.submit(() -> {
            try {
                AuditCache.withRequestContext("leaked-req", () -> {
                    throw new RuntimeException("boom");
                });
            } catch (RuntimeException ignored) {
            }
        }).get();
        String seenByNext = single.submit(AuditCache::currentRequestId).get();
        single.shutdownNow();
        assert seenByNext == null : "ThreadLocal leaked to next pooled task: " + seenByNext;
    }

    private static void testHttpServerConcurrencyMetricsEscapingAndShutdown() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        String trickyId = "acct\"\\1\n";
        engine.createAccount("u1", 4200);
        engine.createAccount(trickyId, 777);

        int bound = 4;
        int port;
        ExecutorService httpClientExec = Executors.newFixedThreadPool(16);
        try (LedgerHttpServer srv = new LedgerHttpServer(engine, 0, bound)) {
            assert srv.getActiveThreadsBound() == bound;
            port = srv.start();
            assertThrows(IllegalStateException.class, () -> {
                try {
                    srv.start();
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }, "double start");

            HttpClient client = HttpClient.newBuilder()
                    .executor(httpClientExec)
                    .build();

            long before = srv.getTotalRequests();
            int totalCalls = 120;
            ExecutorService callers = Executors.newFixedThreadPool(16);
            List<Future<Integer>> futures = new ArrayList<>();
            for (int i = 0; i < totalCalls; i++) {
                futures.add(callers.submit(() -> {
                    HttpResponse<String> r = client.send(
                            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build(),
                            HttpResponse.BodyHandlers.ofString()
                    );
                    return r.statusCode();
                }));
            }
            for (Future<Integer> f : futures) {
                assert f.get(10, TimeUnit.SECONDS) == 200;
            }
            callers.shutdownNow();

            long activeWorkers = Thread.getAllStackTraces().keySet().stream()
                    .filter(t -> t.getName().startsWith("ledger-http-") && t.isAlive())
                    .count();
            assert activeWorkers <= bound : "worker threads exceeded bound: " + activeWorkers + " > " + bound;

            long after = srv.getTotalRequests();
            assert after >= totalCalls : "totalRequests < N: " + after;
            assert after - before == totalCalls : "delta mismatch: " + (after - before);

            // Check /metrics returns exact count including itself
            HttpResponse<String> metrics = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assert metrics.statusCode() == 200;
            long expectedAfterMetrics = after + 1;
            assert metrics.body().equals("{\"totalRequests\":" + expectedAfterMetrics + "}")
                    : "metrics body: " + metrics.body();

            // Check /accounts/{id} including JSON escaping and 404
            String encoded = URLEncoder.encode(trickyId, StandardCharsets.UTF_8).replace("+", "%20");
            HttpResponse<String> accResp = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/" + encoded)).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assert accResp.statusCode() == 200 : "tricky status: " + accResp.statusCode();
            assert accResp.body().equals("{\"accountId\":\"acct\\\"\\\\1\\n\",\"balanceCents\":777}")
                    : "bad JSON escaping: " + accResp.body();

            HttpResponse<String> missing = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/nope")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assert missing.statusCode() == 404;

            // Check 405 on POST
            HttpResponse<String> postResp = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health"))
                            .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assert postResp.statusCode() == 405;
        } finally {
            httpClientExec.shutdownNow();
        }

        // After close(), port must no longer accept connections and no ledger-http-* threads should remain
        boolean refused = false;
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", port), 500);
        } catch (IOException expected) {
            refused = true;
        }
        assert refused : "server port still open after close()";

        long remainingWorkers = Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().startsWith("ledger-http-") && t.isAlive())
                .count();
        assert remainingWorkers == 0 : "leaked worker threads: " + remainingWorkers;
    }
}
