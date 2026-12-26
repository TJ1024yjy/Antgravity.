package exchange;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class HardeningTest {
    private static int passed = 0;

    public static void main(String[] args) throws Exception {
        priceImprovementRefundsDifference();
        iocUnfilledIsCanceledAndUnfrozen();
        fokDoesNotTouchBookWhenUnfillable();
        postOnlyRejectsCrossingOrder();
        stpCancelNewestKeepsMaker();
        decreaseKeepsPriorityAndIncreaseResetsIt();
        slowSymbolDoesNotBlockOtherSymbols();
        concurrentOrdersPreserveConservation();
        walReplayRestoresBalancesBooksAndDigest();
        sagaRetriesCompensatesAndRecovers();

        System.out.println("HARDENING_OK: " + passed + " task-08 tests passed");
    }

    private static void priceImprovementRefundsDifference() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("alice", "USD", 1050);
            engine.deposit("bob", "BTC", 1);
            engine.submitOrder(req("s1", "bob", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
            OrderResult buy = engine.submitOrder(
                    req("b1", "alice", Side.BUY, OrderType.LIMIT, 105, 1, StpMode.NONE));
            check(buy.status() == OrderStatus.FILLED, "buy should fill");
            check(engine.getBalance("alice", "USD").available() == 950,
                    "price improvement should leave 1050-100=950 available");
            check(engine.getBalance("alice", "USD").reserved() == 0,
                    "buyer reserved should be consumed");
            check(engine.getBalance("bob", "USD").available() == 100,
                    "seller receives maker price");
            check(engine.getBalance("bob", "BTC").reserved() == 0,
                    "sold base reserved should be consumed");
        }
        passed++;
    }

    private static void iocUnfilledIsCanceledAndUnfrozen() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("alice", "USD", 1000);
            OrderResult result = engine.submitOrder(
                    req("ioc1", "alice", Side.BUY, OrderType.IOC, 100, 2, StpMode.NONE));
            check(result.status() == OrderStatus.CANCELED, "zero-fill IOC is CANCELED");
            check(result.remainingQty() == 2, "remaining is reported");
            check(engine.getBalance("alice", "USD").available() == 1000,
                    "IOC unfilled freeze is released");
        }
        passed++;
    }

    private static void fokDoesNotTouchBookWhenUnfillable() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("alice", "USD", 1000);
            engine.deposit("bob", "BTC", 1);
            engine.submitOrder(req("s1", "bob", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
            OrderResult fok = engine.submitOrder(
                    req("f1", "alice", Side.BUY, OrderType.FOK, 100, 2, StpMode.NONE));
            check(fok.status() == OrderStatus.REJECTED, "FOK should reject");
            check(engine.getOrderBook("BTC-USD", 10).asks().get(0).totalQuantity() == 1,
                    "FOK rejection must not modify maker book");
            check(engine.getBalance("alice", "USD").available() == 1000,
                    "rejected FOK must not freeze funds");
        }
        passed++;
    }

    private static void postOnlyRejectsCrossingOrder() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("alice", "USD", 1000);
            engine.deposit("bob", "BTC", 1);
            engine.submitOrder(req("s1", "bob", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
            OrderResult post = engine.submitOrder(
                    req("p1", "alice", Side.BUY, OrderType.POST_ONLY, 101, 1, StpMode.NONE));
            check(post.status() == OrderStatus.REJECTED, "crossing POST_ONLY is rejected");
            check(engine.getOrderBook("BTC-USD", 10).bids().isEmpty(),
                    "rejected POST_ONLY does not rest");

            OrderResult passive = engine.submitOrder(
                    req("p2", "alice", Side.BUY, OrderType.POST_ONLY, 99, 1, StpMode.NONE));
            check(passive.status() == OrderStatus.OPEN, "non-crossing POST_ONLY rests");
        }
        passed++;
    }

    private static void stpCancelNewestKeepsMaker() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("same", "USD", 1000);
            engine.deposit("same", "BTC", 2);
            engine.submitOrder(req("old-sell", "same", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
            OrderResult result = engine.submitOrder(
                    req("new-buy", "same", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.CANCEL_NEWEST));
            check(result.status() == OrderStatus.CANCELED, "newest STP order canceled");
            check(result.trades().isEmpty(), "STP must not produce self trade");
            check(engine.getOrderBook("BTC-USD", 10).asks().get(0).totalQuantity() == 1,
                    "older maker remains");
            check(engine.getBalance("same", "BTC").reserved() == 1,
                    "older sell remains frozen");
            check(engine.getBalance("same", "USD").available() == 1000,
                    "canceled buy freeze released");
        }
        passed++;
    }

    private static void decreaseKeepsPriorityAndIncreaseResetsIt() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("alice", "USD", 100000);
            engine.deposit("bob", "BTC", 20);

            engine.submitOrder(req("s1", "bob", Side.SELL, OrderType.LIMIT, 100, 2, StpMode.NONE));
            engine.submitOrder(req("s2", "bob", Side.SELL, OrderType.LIMIT, 100, 2, StpMode.NONE));
            OrderResult modified = engine.modifyOrder("BTC-USD", "s1", 100, 1);
            check(modified.status() == OrderStatus.OPEN, "decrease remains open");
            OrderResult buy = engine.submitOrder(
                    req("b1", "alice", Side.BUY, OrderType.LIMIT, 100, 2, StpMode.NONE));
            check(buy.trades().size() == 2, "two fills expected");
            check(buy.trades().get(0).sellOrderId().equals("s1"), "decreased order keeps priority");
            check(buy.trades().get(1).sellOrderId().equals("s2"), "second maker follows");
        }

        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("alice", "USD", 100000);
            engine.deposit("bob", "BTC", 20);
            engine.submitOrder(req("s1", "bob", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
            engine.submitOrder(req("s2", "bob", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
            OrderResult modified = engine.modifyOrder("BTC-USD", "s1", 100, 2);
            check(modified.status() == OrderStatus.OPEN, "increased order re-enters queue");
            OrderResult buy = engine.submitOrder(
                    req("b1", "alice", Side.BUY, OrderType.LIMIT, 100, 2, StpMode.NONE));
            check(buy.trades().size() == 2, "two fills expected");
            check(buy.trades().get(0).sellOrderId().equals("s2"), "older s2 wins after requeue");
            check(buy.trades().get(1).sellOrderId().equals("s1"), "increased s1 moves to tail");
        }
        passed++;
    }

    private static void slowSymbolDoesNotBlockOtherSymbols() throws Exception {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("SLOW-USD");
            for (int i = 0; i < 4; i++) {
                engine.registerSymbol("FAST" + i + "-USD");
            }
            engine.setTradeListener("SLOW-USD", trade -> {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });

            ExecutorService pool = Executors.newFixedThreadPool(8);
            CountDownLatch slowDone = new CountDownLatch(20);
            for (int i = 0; i < 20; i++) {
                final int id = i;
                pool.submit(() -> {
                    try {
                        engine.deposit("slow-maker", "SLOW", 1000);
                        engine.deposit("slow-taker", "USD", 100000);
                        engine.submitOrder(req("sm" + id, "slow-maker", "SLOW-USD",
                                Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
                        engine.submitOrder(req("sb" + id, "slow-taker", "SLOW-USD",
                                Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                    } finally {
                        slowDone.countDown();
                    }
                });
            }

            long start = System.nanoTime();
            for (int i = 0; i < 800; i++) {
                int symbol = i % 4;
                String name = "FAST" + symbol + "-USD";
                engine.deposit("fast" + (i % 8), "USD", 100000);
                OrderResult result = engine.submitOrder(req("f" + i, "fast" + (i % 8),
                        name, Side.BUY, OrderType.LIMIT, 90, 1, StpMode.NONE));
                check(result.status() == OrderStatus.OPEN, "fast resting order");
                engine.cancelOrder(name, "f" + i);
            }
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            check(elapsedMs < 1000, "fast symbols should not wait for slow listener: " + elapsedMs + "ms");

            slowDone.await(10, TimeUnit.SECONDS);
            pool.shutdownNow();
        }
        passed++;
    }

    private static void concurrentOrdersPreserveConservation() throws Exception {
        int symbols = 8;
        int threads = 8;
        int perThread = 3000;
        long initial = 1_000_000_000L;
        try (MatchingEngine engine = new MatchingEngine()) {
            for (int s = 0; s < symbols; s++) {
                engine.registerSymbol("A" + s + "-USD");
            }
            for (int u = 0; u < threads; u++) {
                engine.deposit("u" + u, "USD", initial);
                for (int s = 0; s < symbols; s++) {
                    engine.deposit("u" + u, "A" + s, initial);
                }
            }

            ExecutorService pool = Executors.newFixedThreadPool(threads);
            ConcurrentLinkedQueue<String[]> cancellations = new ConcurrentLinkedQueue<>();
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int threadId = t;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < perThread; i++) {
                        int symbolIndex = (threadId + i) % symbols;
                        String symbol = "A" + symbolIndex + "-USD";
                        String id = threadId + "-" + i;
                        Side side = (i & 1) == 0 ? Side.BUY : Side.SELL;
                        OrderType type = i % 7 == 0 ? OrderType.IOC : OrderType.LIMIT;
                        long price = 90 + (i % 25);
                        OrderResult result = engine.submitOrder(req(
                                id, "u" + threadId, symbol, side, type, price, 1, StpMode.NONE));
                        check(result != null, "result");
                        if (type == OrderType.LIMIT && result.remainingQty() > 0 && i % 3 == 0) {
                            cancellations.add(new String[]{symbol, id});
                        }
                        if (i % 11 == 0) {
                            String[] old = cancellations.poll();
                            if (old != null) {
                                engine.cancelOrder(old[0], old[1]);
                            }
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
            pool.shutdown();

            long totalUsd = 0;
            for (int u = 0; u < threads; u++) {
                BalanceSnapshot usd = engine.getBalance("u" + u, "USD");
                check(usd.available() >= 0 && usd.reserved() >= 0, "non-negative USD");
                totalUsd += usd.available() + usd.reserved();
                for (int s = 0; s < symbols; s++) {
                    BalanceSnapshot base = engine.getBalance("u" + u, "A" + s);
                    check(base.available() >= 0 && base.reserved() >= 0, "non-negative base");
                }
            }
            check(totalUsd == threads * initial, "USD conservation: " + totalUsd);
            for (int s = 0; s < symbols; s++) {
                long totalBase = 0;
                for (int u = 0; u < threads; u++) {
                    BalanceSnapshot base = engine.getBalance("u" + u, "A" + s);
                    totalBase += base.available() + base.reserved();
                }
                check(totalBase == threads * initial, "base conservation for A" + s);
            }
        }
        passed++;
    }

    private static void walReplayRestoresBalancesBooksAndDigest() throws Exception {
        Path file = Files.createTempFile("task08-wal", ".log");
        String digestBefore;
        OrderBookSnapshot bookBefore;
        BalanceSnapshot aliceBefore;
        BalanceSnapshot bobBefore;
        try (MatchingEngine engine = new MatchingEngine(file)) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("alice", "USD", 10000);
            engine.deposit("bob", "BTC", 5);
            engine.submitOrder(req("s1", "bob", Side.SELL, OrderType.LIMIT, 100, 3, StpMode.NONE));
            engine.submitOrder(req("b1", "alice", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
            engine.modifyOrder("BTC-USD", "s1", 100, 2);
            engine.submitOrder(req("s2", "bob", Side.SELL, OrderType.LIMIT, 101, 1, StpMode.NONE));
            engine.cancelOrder("BTC-USD", "s2");
            digestBefore = engine.getStateDigest();
            bookBefore = engine.getOrderBook("BTC-USD", 10);
            aliceBefore = engine.getBalance("alice", "USD");
            bobBefore = engine.getBalance("bob", "BTC");
        }

        try (MatchingEngine recovered = new MatchingEngine(file)) {
            check(recovered.getStateDigest().equals(digestBefore), "digest replay mismatch");
            check(recovered.getBalance("alice", "USD").equals(aliceBefore), "Alice balance replay");
            check(recovered.getBalance("bob", "BTC").equals(bobBefore), "Bob balance replay");
            OrderBookSnapshot bookAfter = recovered.getOrderBook("BTC-USD", 10);
            check(bookAfter.equals(bookBefore), "book depth replay mismatch");
        }
        Files.deleteIfExists(file);
        passed++;
    }

    private static void sagaRetriesCompensatesAndRecovers() {
        SagaOrchestrator saga = new SagaOrchestrator(null, 2);
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger compensations = new AtomicInteger();
        SagaStatus status = saga.executeSaga("retry-success", List.of(new SagaStep() {
            @Override public String name() { return "flaky"; }
            @Override public void execute(String sagaId) {
                if (attempts.incrementAndGet() < 3) {
                    throw new IllegalStateException("try again");
                }
            }
            @Override public void compensate(String sagaId) {
                compensations.incrementAndGet();
            }
        }));
        check(status == SagaStatus.COMPLETED, "retry eventually completes");
        check(attempts.get() == 3, "1 + 2 retries");
        check(compensations.get() == 0, "no compensation after success");
        check(saga.executeSaga("retry-success", List.of()) == SagaStatus.COMPLETED,
                "completed saga is idempotent");

        Path crashLog;
        try {
            crashLog = Files.createTempFile("saga-crash", ".log");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        AtomicInteger execute1 = new AtomicInteger();
        AtomicInteger execute2 = new AtomicInteger();
        AtomicInteger execute3 = new AtomicInteger();
        AtomicInteger compensate1 = new AtomicInteger();
        AtomicInteger compensate2 = new AtomicInteger();

        SagaStep step1 = new CountingStep("s1", execute1, compensate1, false);
        SagaStep step2 = new CountingStep("s2", execute2, compensate2, false);
        SagaStep step3 = new CountingStep("s3", execute3, new AtomicInteger(), true);
        SagaOrchestrator first = new SagaOrchestrator(crashLog, 0);
        SagaStatus failed = first.executeSaga("crash-saga", List.of(step1, step2, step3));
        check(failed == SagaStatus.FAILED, "compensation failure is persisted as FAILED");
        check(compensate2.get() == 1, "step2 compensated before crash point");
        check(compensate1.get() == 1, "step1 attempted and failed");

        SagaOrchestrator recovered = new SagaOrchestrator(crashLog, 0);
        Map<String, SagaStatus> resumed = recovered.resumePendingSagas(
                Map.of("crash-saga", List.of(step1, step2, step3)));
        check(resumed.get("crash-saga") == SagaStatus.COMPENSATED, "resume completes compensation");
        check(compensate2.get() == 1, "already compensated step2 is not repeated");
        check(compensate1.get() == 2, "only failed step1 compensation is retried");
        check(recovered.getStatus("crash-saga") == SagaStatus.COMPENSATED, "terminal status");
        passed++;
    }

    private static OrderRequest req(String id, String user, Side side, OrderType type,
                                    long price, long qty, StpMode stp) {
        return new OrderRequest(id, user, "BTC-USD", side, type, price, qty, stp);
    }

    private static OrderRequest req(String id, String user, String symbol, Side side,
                                    OrderType type, long price, long qty, StpMode stp) {
        return new OrderRequest(id, user, symbol, side, type, price, qty, stp);
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static final class CountingStep implements SagaStep {
        private final String name;
        private final AtomicInteger executes;
        private final AtomicInteger compensations;
        private final boolean failExecution;
        private boolean compensationFailedOnce;

        CountingStep(String name, AtomicInteger executes, AtomicInteger compensations,
                     boolean failExecution) {
            this.name = name;
            this.executes = executes;
            this.compensations = compensations;
            this.failExecution = failExecution;
        }

        @Override public String name() { return name; }

        @Override public void execute(String sagaId) {
            executes.incrementAndGet();
            if (failExecution) {
                throw new IllegalStateException("execution failed");
            }
        }

        @Override public void compensate(String sagaId) {
            int count = compensations.incrementAndGet();
            if ("s1".equals(name) && !compensationFailedOnce) {
                compensationFailedOnce = true;
                throw new IllegalStateException("compensation crash");
            }
        }
    }
}
