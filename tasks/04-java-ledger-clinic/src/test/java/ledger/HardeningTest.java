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
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class HardeningTest {
    public static void main(String[] args) throws Exception {
        testConcurrentTransfers();
        testBatchRollbackIdempotencyAndChain();
        testKeysetPaginationAndSla();
        testLruAndRequestContext();
        testHttpConcurrencyAndClose();
        System.out.println("HARDENING_OK: task-04 hardening tests passed");
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void testConcurrentTransfers() throws Exception {
        LedgerEngine engine = new LedgerEngine(128);
        engine.createAccount("a", 2_000_000);
        engine.createAccount("b", 2_000_000);
        engine.createAccount("c", 1_000_000);

        int threads = 16;
        int iterations = 200;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();

        for (int t = 0; t < threads; t++) {
            int seed = t;
            futures.add(pool.submit(() -> {
                start.await();
                Random random = new Random(seed);
                for (int i = 0; i < iterations; i++) {
                    int mode = random.nextInt(3);
                    if (mode == 0) {
                        engine.transfer("a", "b", 1, "x");
                    } else if (mode == 1) {
                        engine.transfer("b", "a", 1, "x");
                    } else {
                        engine.transfer("a", "c", 1, "x");
                    }
                }
                return null;
            }));
        }

        start.countDown();
        for (Future<?> future : futures) {
            future.get(10, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        check(engine.getBalance("a") >= 0, "a negative");
        check(engine.getBalance("b") >= 0, "b negative");
        check(engine.getBalance("c") >= 0, "c negative");
        check(engine.getTotalSystemBalance() == 5_000_000, "total balance changed");
    }

    private static List<LedgerEntry> collectAll(LedgerEngine engine, String account) {
        List<LedgerEntry> all = new ArrayList<>();
        String cursor = null;
        do {
            PageResult page = engine.queryLedger(account, 0, Long.MAX_VALUE, cursor, 100);
            all.addAll(page.items());
            cursor = page.nextCursor();
        } while (cursor != null);
        return all;
    }

    private static void testBatchRollbackIdempotencyAndChain() {
        LedgerEngine engine = new LedgerEngine(128);
        engine.createAccount("a", 100);
        engine.createAccount("b", 0);
        engine.createAccount("c", 0);
        engine.createAccount("d", 1_000);

        List<TransferInstruction> failing = List.of(
                new TransferInstruction("a", "b", 100, "chain-1"),
                new TransferInstruction("b", "c", 200, "chain-2")
        );

        boolean failed = false;
        try {
            engine.applySettlementBatch("batch-chain", failing);
        } catch (LedgerException expected) {
            failed = true;
        }
        check(failed, "expected insufficient batch failure");
        check(engine.getBalance("a") == 100, "rollback a");
        check(engine.getBalance("b") == 0, "rollback b");
        check(engine.getBalance("c") == 0, "rollback c");
        check(collectAll(engine, "a").isEmpty(), "failed batch wrote a entries");
        check(collectAll(engine, "b").isEmpty(), "failed batch wrote b entries");

        engine.transfer("d", "b", 200, "external top-up");

        List<String> firstIds = engine.applySettlementBatch("batch-chain", failing);
        check(firstIds.size() == 2, "successful retry ids");
        check(engine.getBalance("a") == 0, "chain a");
        check(engine.getBalance("b") == 100, "chain b");
        check(engine.getBalance("c") == 200, "chain c");

        List<String> replayIds = engine.applySettlementBatch("batch-chain", failing);
        check(firstIds.equals(replayIds), "idempotent batch ids");
        check(engine.getBalance("a") == 0, "replay changed a");
        check(engine.getBalance("b") == 100, "replay changed b");
        check(engine.getBalance("c") == 200, "replay changed c");
        check(collectAll(engine, "c").size() == 1, "replay duplicated entries");
    }

    private static void testKeysetPaginationAndSla() {
        LedgerEngine engine = new LedgerEngine(256);
        int accountCount = 100;
        int perAccount = 500;
        Random random = new Random(42);

        for (int a = 0; a < accountCount; a++) {
            String account = "acc-" + a;
            for (int i = 0; i < perAccount; i++) {
                long ts = 1_700_000_000_000L + random.nextInt(10_000_000);
                engine.recordEntryForTesting(account, "cp", i - 250, ts, "note");
            }
        }

        String account = "acc-7";
        List<LedgerEntry> entries = new ArrayList<>();
        String cursor = null;
        int pages = 0;
        do {
            PageResult page = engine.queryLedger(account, 0, Long.MAX_VALUE, cursor, 73);
            check(page.items().size() <= 73, "page size");
            for (LedgerEntry entry : page.items()) {
                if (!entries.isEmpty()) {
                    LedgerEntry previous = entries.get(entries.size() - 1);
                    int compare = Long.compare(previous.timestampMs(), entry.timestampMs());
                    check(
                            compare > 0 || (compare == 0 && previous.txId().compareTo(entry.txId()) > 0),
                            "order violation"
                    );
                }
                entries.add(entry);
            }
            cursor = page.nextCursor();
            pages++;
        } while (cursor != null && pages < 20);

        check(entries.size() == perAccount, "cursor pagination count: " + entries.size());
        Set<String> ids = new HashSet<>();
        for (LedgerEntry entry : entries) {
            check(ids.add(entry.txId()), "duplicate cursor item");
        }

        // Insert a newer write after the first page; keyset traversal must not
        // jump to the new head or duplicate/skip older cursor positions.
        String firstCursor = engine.queryLedger(account, 0, Long.MAX_VALUE, null, 50).nextCursor();
        engine.recordEntryForTesting(account, "cp", 1, Long.MAX_VALUE - 1, "newer");
        PageResult afterNewWrite = engine.queryLedger(account, 0, Long.MAX_VALUE, firstCursor, 50);
        check(afterNewWrite.items().stream().noneMatch(e -> e.timestampMs() == Long.MAX_VALUE - 1),
                "new head write leaked into keyset continuation");

        long start = System.nanoTime();
        for (int i = 0; i < 200; i++) {
            String randomAccount = "acc-" + random.nextInt(accountCount);
            long from = 1_700_000_000_000L + random.nextInt(5_000_000);
            long to = from + 2_000_000;
            PageResult page = engine.queryLedger(randomAccount, from, to, null, 50);
            check(page.items().size() <= 50, "sla page size");
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        check(elapsedMs < 1_000, "200 queries unexpectedly slow: " + elapsedMs + "ms");
    }

    private static void testLruAndRequestContext() {
        AuditCache cache = new AuditCache(3);
        cache.put("a", new byte[]{1});
        cache.put("b", new byte[]{2});
        cache.put("c", new byte[]{3});
        cache.get("a");
        cache.put("d", new byte[]{4});

        check(cache.size() == 3, "LRU size");
        check(cache.get("b") == null, "LRU eviction");
        check(cache.get("a") != null && cache.get("c") != null && cache.get("d") != null,
                "LRU survivors");

        byte[] value = cache.get("a");
        value[0] = 99;
        check(cache.get("a")[0] == 1, "cache value aliasing");

        AuditCache.withRequestContext("outer", () -> {
            check("outer".equals(AuditCache.currentRequestId()), "outer context");
            return AuditCache.withRequestContext("inner", () -> {
                check("inner".equals(AuditCache.currentRequestId()), "inner context");
                return null;
            });
        });
        check(AuditCache.currentRequestId() == null, "context leaked after outer");

        try {
            AuditCache.withRequestContext("error", () -> {
                throw new IllegalStateException("boom");
            });
        } catch (IllegalStateException expected) {
            // ignored
        }
        check(AuditCache.currentRequestId() == null, "context leaked after exception");
    }

    private static void testHttpConcurrencyAndClose() throws Exception {
        LedgerEngine engine = new LedgerEngine(16);
        engine.createAccount("u1", 4200);

        try (LedgerHttpServer server = new LedgerHttpServer(engine, 0, 4)) {
            int port = server.start();
            check(server.getActiveThreadsBound() == 4, "thread bound");

            int requests = 60;
            CountDownLatch latch = new CountDownLatch(requests);
            ExecutorService pool = Executors.newFixedThreadPool(12);
            AtomicInteger ok = new AtomicInteger();
            ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            HttpClient client = HttpClient.newHttpClient();

            for (int i = 0; i < requests; i++) {
                pool.submit(() -> {
                    try {
                        HttpResponse<String> response = client.send(
                                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health"))
                                        .GET().build(),
                                HttpResponse.BodyHandlers.ofString()
                        );
                        if (response.statusCode() == 200) {
                            ok.incrementAndGet();
                        }
                    } catch (Throwable t) {
                        errors.add(t);
                    } finally {
                        latch.countDown();
                    }
                });
            }

            check(latch.await(10, TimeUnit.SECONDS), "http requests timed out");
            pool.shutdownNow();
            check(errors.isEmpty(), "http errors: " + errors);
            check(ok.get() == requests, "successful responses");
            check(server.getTotalRequests() >= requests, "atomic request count");
        }
    }
}
