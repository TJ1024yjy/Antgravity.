package exchange;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class ComprehensiveTest {
    public static void main(String[] args) throws Exception {
        SmokeTest.main(args);
        testAllOrderTypesPriceImprovementStpAndModifyPriority();
        testSlowListenerSymbolIsolationAntiCoarseLock();
        testHighThroughput24kOrdersAndAssetConservation();
        testDeterministicWalReplay();
        testSagaRetriesReverseCompensationAndCrashRecovery();
        System.out.println("COMPREHENSIVE_OK: all Task 08 L5 tests & SLAs passed!");
    }

    private static void testAllOrderTypesPriceImprovementStpAndModifyPriority() {
        try (MatchingEngine eng = new MatchingEngine()) {
            eng.registerSymbol("ETH-USD");
            eng.deposit("buyer", "USD", 10_000);
            eng.deposit("seller", "ETH", 100);
            eng.deposit("seller2", "ETH", 100);

            // 1. Price-time FIFO + Maker-Price Execution + Price Improvement Refund
            eng.submitOrder(new OrderRequest("s1", "seller", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            eng.submitOrder(new OrderRequest("s2", "seller2", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));

            // Buyer bids 105 for 6 -> fills 5 from s1 @ 100 and 1 from s2 @ 100!
            // Frozen = 630, spent = 600, price improvement refund = 30 -> buyer USD available = 9400, reserved = 0!
            OrderResult buy1 = eng.submitOrder(new OrderRequest("b1", "buyer", "ETH-USD", Side.BUY, OrderType.LIMIT, 105, 6, StpMode.NONE));
            assert buy1.status() == OrderStatus.FILLED;
            assert buy1.trades().size() == 2;
            assert buy1.trades().get(0).sellOrderId().equals("s1") && buy1.trades().get(0).priceTicks() == 100;
            assert buy1.trades().get(1).sellOrderId().equals("s2") && buy1.trades().get(1).quantity() == 1;
            assert eng.getBalance("buyer", "USD").equals(new BalanceSnapshot(9_400, 0)) : "price improvement refund bug: " + eng.getBalance("buyer", "USD");
            assert eng.getBalance("buyer", "ETH").equals(new BalanceSnapshot(6, 0));

            // 2. POST_ONLY crossing rejection vs passive resting
            OrderResult poReject = eng.submitOrder(new OrderRequest("po-bad", "buyer", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 100, 1, StpMode.NONE));
            assert poReject.status() == OrderStatus.REJECTED;
            OrderResult poOpen = eng.submitOrder(new OrderRequest("po-ok", "buyer", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 95, 2, StpMode.NONE));
            assert poOpen.status() == OrderStatus.OPEN;
            assert eng.cancelOrder("ETH-USD", "po-ok");

            // 3. FOK all-or-nothing (s2 only has 4 left @ 100; FOK for 5 @ 100 must REJECT without touching s2!)
            OrderResult fokReject = eng.submitOrder(new OrderRequest("fok-bad", "buyer", "ETH-USD", Side.BUY, OrderType.FOK, 100, 5, StpMode.NONE));
            assert fokReject.status() == OrderStatus.REJECTED;
            assert eng.getOrderBook("ETH-USD", 5).asks().get(0).totalQuantity() == 4 : "FOK reject touched resting order!";

            OrderResult fokOk = eng.submitOrder(new OrderRequest("fok-ok", "buyer", "ETH-USD", Side.BUY, OrderType.FOK, 100, 4, StpMode.NONE));
            assert fokOk.status() == OrderStatus.FILLED && fokOk.filledQty() == 4;
            assert eng.getOrderBook("ETH-USD", 5).asks().isEmpty();

            // 4. IOC partial fill & unfreeze + MARKET BUY actual-cost validation
            eng.submitOrder(new OrderRequest("s3", "seller", "ETH-USD", Side.SELL, OrderType.LIMIT, 110, 3, StpMode.NONE));
            OrderResult ioc = eng.submitOrder(new OrderRequest("ioc-1", "buyer", "ETH-USD", Side.BUY, OrderType.IOC, 110, 5, StpMode.NONE));
            assert ioc.status() == OrderStatus.PARTIAL && ioc.filledQty() == 3;
            assert eng.getBalance("buyer", "USD").reserved() == 0;
            assert eng.getOrderBook("ETH-USD", 5).bids().isEmpty();

            eng.submitOrder(new OrderRequest("s4", "seller", "ETH-USD", Side.SELL, OrderType.LIMIT, 200, 2, StpMode.NONE));
            OrderResult mktBuy = eng.submitOrder(new OrderRequest("mkt-1", "buyer", "ETH-USD", Side.BUY, OrderType.MARKET, 0, 5, StpMode.NONE));
            assert mktBuy.status() == OrderStatus.PARTIAL && mktBuy.filledQty() == 2;
            assert eng.getBalance("buyer", "USD").reserved() == 0;

            // 5. STP CANCEL_NEWEST & CANCEL_OLDEST
            eng.deposit("selfUser", "USD", 5_000);
            eng.deposit("selfUser", "ETH", 50);
            eng.submitOrder(new OrderRequest("self-ask-1", "selfUser", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 4, StpMode.NONE));
            eng.submitOrder(new OrderRequest("other-ask-2", "seller", "ETH-USD", Side.SELL, OrderType.LIMIT, 101, 4, StpMode.NONE));

            // FOK with STP excluding self-ask-1: asks have 4 (self) + 4 (other) = 4 fillable < 5 -> REJECTED without touching self-ask-1!
            OrderResult fokStp = eng.submitOrder(new OrderRequest("self-fok", "selfUser", "ETH-USD", Side.BUY, OrderType.FOK, 101, 5, StpMode.CANCEL_OLDEST));
            assert fokStp.status() == OrderStatus.REJECTED;
            assert eng.getOrderBook("ETH-USD", 5).asks().get(0).priceTicks() == 100;

            // CANCEL_NEWEST cancels taker, leaves self-ask-1 on book
            OrderResult stpNewest = eng.submitOrder(new OrderRequest("self-buy-n", "selfUser", "ETH-USD", Side.BUY, OrderType.LIMIT, 101, 3, StpMode.CANCEL_NEWEST));
            assert stpNewest.status() == OrderStatus.CANCELED && stpNewest.filledQty() == 0;
            assert eng.getOrderBook("ETH-USD", 5).asks().get(0).priceTicks() == 100;

            // CANCEL_OLDEST cancels self-ask-1 and continues to match other-ask-2!
            OrderResult stpOldest = eng.submitOrder(new OrderRequest("self-buy-o", "selfUser", "ETH-USD", Side.BUY, OrderType.LIMIT, 101, 3, StpMode.CANCEL_OLDEST));
            assert stpOldest.status() == OrderStatus.FILLED && stpOldest.filledQty() == 3;
            assert stpOldest.trades().get(0).sellOrderId().equals("other-ask-2");
            eng.cancelOrder("ETH-USD", "other-ask-2");

            // 6. modifyOrder priority preservation on quantity reduction vs re-queue on increase
            eng.submitOrder(new OrderRequest("q1", "seller", "ETH-USD", Side.SELL, OrderType.LIMIT, 120, 10, StpMode.NONE));
            eng.submitOrder(new OrderRequest("q2", "seller2", "ETH-USD", Side.SELL, OrderType.LIMIT, 120, 5, StpMode.NONE));

            // Reduce q1 from 10 -> 4 at same price 120 -> MUST stay ahead of q2!
            OrderResult modReduce = eng.modifyOrder("ETH-USD", "q1", 120, 4);
            assert modReduce.status() == OrderStatus.OPEN && modReduce.remainingQty() == 4;

            OrderResult probe1 = eng.submitOrder(new OrderRequest("p1", "buyer", "ETH-USD", Side.BUY, OrderType.IOC, 120, 2, StpMode.NONE));
            assert probe1.trades().get(0).sellOrderId().equals("q1") : "reduce lost FIFO priority!";

            // Increase q1 from remaining 2 -> 6 at same price 120 -> MUST lose priority and move behind q2!
            OrderResult modInc = eng.modifyOrder("ETH-USD", "q1", 120, 6);
            assert modInc.status() == OrderStatus.OPEN;

            OrderResult probe2 = eng.submitOrder(new OrderRequest("p2", "buyer", "ETH-USD", Side.BUY, OrderType.IOC, 120, 2, StpMode.NONE));
            assert probe2.trades().get(0).sellOrderId().equals("q2") : "increase did not re-queue behind q2!";
        }
    }

    private static void testSlowListenerSymbolIsolationAntiCoarseLock() throws Exception {
        try (MatchingEngine eng = new MatchingEngine()) {
            eng.registerSymbol("SLOW-USD");
            for (int i = 1; i <= 4; i++) {
                eng.registerSymbol("FAST" + i + "-USD");
            }

            for (int u = 0; u < 10; u++) {
                String uid = "iso-u" + u;
                eng.deposit(uid, "USD", 10_000_000);
                eng.deposit(uid, "SLOW", 100_000);
                for (int i = 1; i <= 4; i++) {
                    eng.deposit(uid, "FAST" + i, 100_000);
                }
            }

            CountDownLatch slowInsideListener = new CountDownLatch(1);
            eng.setTradeListener("SLOW-USD", tr -> {
                slowInsideListener.countDown();
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });

            ExecutorService slowPool = Executors.newFixedThreadPool(2);
            AtomicBoolean keepSlowRunning = new AtomicBoolean(true);
            AtomicInteger slowSeq = new AtomicInteger(0);
            for (int s = 0; s < 2; s++) {
                slowPool.submit(() -> {
                    while (keepSlowRunning.get()) {
                        int n = slowSeq.incrementAndGet();
                        eng.submitOrder(new OrderRequest("sl-s-" + n, "iso-u0", "SLOW-USD", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
                        eng.submitOrder(new OrderRequest("sl-b-" + n, "iso-u1", "SLOW-USD", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                    }
                });
            }

            assert slowInsideListener.await(2, TimeUnit.SECONDS) : "slow listener never triggered";

            // Now submit 800 orders across FAST1-USD..FAST4-USD concurrently -> SLA < 300ms!
            ExecutorService fastPool = Executors.newFixedThreadPool(4);
            long t0 = System.nanoTime();
            List<Future<?>> fastFutures = new ArrayList<>();
            for (int f = 1; f <= 4; f++) {
                final String sym = "FAST" + f + "-USD";
                final String buyer = "iso-u" + (f * 2);
                final String seller = "iso-u" + (f * 2 + 1);
                fastFutures.add(fastPool.submit(() -> {
                    for (int k = 0; k < 100; k++) {
                        eng.submitOrder(new OrderRequest(sym + "-s-" + k, seller, sym, Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
                        eng.submitOrder(new OrderRequest(sym + "-b-" + k, buyer, sym, Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                    }
                }));
            }
            for (Future<?> fut : fastFutures) {
                fut.get(5, TimeUnit.SECONDS);
            }
            long fastMs = (System.nanoTime() - t0) / 1_000_000L;
            keepSlowRunning.set(false);
            fastPool.shutdownNow();
            slowPool.shutdownNow();
            slowPool.awaitTermination(2, TimeUnit.SECONDS);

            System.out.println("800 fast orders during 50ms slow-listener hammering: " + fastMs + " ms (SLA < 300 ms)");
            assert fastMs < 300 : "Coarse lock detected! Fast symbols took " + fastMs + " ms >= 300 ms";
        }
    }

    private static void testHighThroughput24kOrdersAndAssetConservation() throws Exception {
        try (MatchingEngine eng = new MatchingEngine()) {
            int numSymbols = 8;
            int numUsers = 32;
            long usdPerUser = 50_000_000L;
            long basePerUser = 500_000L;

            for (int s = 0; s < numSymbols; s++) {
                eng.registerSymbol("SYM" + s + "-USD");
            }
            for (int u = 0; u < numUsers; u++) {
                String uid = "u" + u;
                eng.deposit(uid, "USD", usdPerUser);
                for (int s = 0; s < numSymbols; s++) {
                    eng.deposit(uid, "SYM" + s, basePerUser);
                }
            }

            int threads = 8;
            int opsPerThread = 3_200; // 25,600 operations (> 24,000)
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            long t0 = System.nanoTime();
            List<Future<?>> futures = new ArrayList<>();

            for (int t = 0; t < threads; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    Random rnd = new Random(9000 + tid);
                    List<String> recentOpenIds = new ArrayList<>();
                    List<String> recentSyms = new ArrayList<>();
                    for (int i = 0; i < opsPerThread; i++) {
                        int symIdx = (tid + i) % numSymbols;
                        String sym = "SYM" + symIdx + "-USD";
                        String uid = "u" + rnd.nextInt(numUsers);
                        int action = rnd.nextInt(10);
                        if (action == 0 && !recentOpenIds.isEmpty()) {
                            int idx = recentOpenIds.size() - 1;
                            eng.cancelOrder(recentSyms.remove(idx), recentOpenIds.remove(idx));
                        } else {
                            Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
                            OrderType type = (action <= 6) ? OrderType.LIMIT : (action <= 8 ? OrderType.IOC : OrderType.FOK);
                            long price = 95 + rnd.nextInt(11);
                            long qty = 1 + rnd.nextInt(5);
                            String oid = "o-" + tid + "-" + i;
                            OrderResult res = eng.submitOrder(new OrderRequest(oid, uid, sym, side, type, price, qty, StpMode.CANCEL_OLDEST));
                            if (res.status() == OrderStatus.OPEN || res.status() == OrderStatus.PARTIAL) {
                                if (type == OrderType.LIMIT) {
                                    recentOpenIds.add(oid);
                                    recentSyms.add(sym);
                                }
                            }
                        }
                    }
                }));
            }

            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            pool.shutdownNow();
            System.out.println("25,600 concurrent orders elapsed: " + elapsedMs + " ms (SLA < 2000 ms)");
            assert elapsedMs < 2000 : "Throughput SLA violated: " + elapsedMs + " ms";

            // Verify strict global asset conservation
            long sumUsd = 0;
            for (int u = 0; u < numUsers; u++) {
                BalanceSnapshot b = eng.getBalance("u" + u, "USD");
                assert b.available() >= 0 && b.reserved() >= 0 : "negative USD balance: " + b;
                sumUsd += b.available() + b.reserved();
            }
            assert sumUsd == numUsers * usdPerUser : "USD conservation violated: " + sumUsd + " != " + (numUsers * usdPerUser);

            for (int s = 0; s < numSymbols; s++) {
                String asset = "SYM" + s;
                long sumAsset = 0;
                for (int u = 0; u < numUsers; u++) {
                    BalanceSnapshot b = eng.getBalance("u" + u, asset);
                    assert b.available() >= 0 && b.reserved() >= 0 : "negative " + asset + " balance";
                    sumAsset += b.available() + b.reserved();
                }
                assert sumAsset == numUsers * basePerUser : asset + " conservation violated: " + sumAsset;
            }
        }
    }

    private static void testDeterministicWalReplay() throws Exception {
        Path tmpDir = Files.createTempDirectory("exchange-wal-");
        Path wal = tmpDir.resolve("engine.wal");
        try {
            String expectedDigest;
            OrderBookSnapshot expectedBtcBook;
            BalanceSnapshot expectedAliceUsd;
            BalanceSnapshot expectedBobBtc;

            try (MatchingEngine live = new MatchingEngine(wal)) {
                live.registerSymbol("BTC-USD");
                live.registerSymbol("SOL-USD");
                live.deposit("alice", "USD", 50_000);
                live.deposit("bob", "BTC", 20);
                live.deposit("bob", "SOL", 100);

                live.submitOrder(new OrderRequest("o1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 10, StpMode.NONE));
                live.submitOrder(new OrderRequest("o2", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 4, StpMode.NONE));
                live.modifyOrder("BTC-USD", "o1", 102, 5);
                live.submitOrder(new OrderRequest("o3", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 98, 6, StpMode.NONE));
                live.submitOrder(new OrderRequest("o4", "bob", "SOL-USD", Side.SELL, OrderType.LIMIT, 25, 10, StpMode.NONE));
                live.cancelOrder("SOL-USD", "o4");

                expectedDigest = live.getStateDigest();
                expectedBtcBook = live.getOrderBook("BTC-USD", 10);
                expectedAliceUsd = live.getBalance("alice", "USD");
                expectedBobBtc = live.getBalance("bob", "BTC");
            }

            try (MatchingEngine replayed = new MatchingEngine(wal)) {
                assert replayed.getBalance("alice", "USD").equals(expectedAliceUsd) : "replayed alice USD mismatch";
                assert replayed.getBalance("bob", "BTC").equals(expectedBobBtc) : "replayed bob BTC mismatch";
                assert replayed.getOrderBook("BTC-USD", 10).equals(expectedBtcBook) : "replayed orderbook mismatch";
                assert replayed.getStateDigest().equals(expectedDigest) : "replayed state digest mismatch";
            }
        } finally {
            Files.deleteIfExists(wal);
            Files.deleteIfExists(tmpDir);
        }
    }

    private static void testSagaRetriesReverseCompensationAndCrashRecovery() throws Exception {
        Path tmpDir = Files.createTempDirectory("saga-wal-");
        Path sagaLog = tmpDir.resolve("saga.wal");
        try {
            // 1. Transient retry succeeds + terminal idempotency
            SagaOrchestrator orch1 = new SagaOrchestrator(sagaLog, 2);
            AtomicInteger step2Tries = new AtomicInteger(0);
            AtomicInteger step1Execs = new AtomicInteger(0);

            List<SagaStep> okSteps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "s1"; }
                        @Override public void execute(String id) { step1Execs.incrementAndGet(); }
                        @Override public void compensate(String id) {}
                    },
                    new SagaStep() {
                        @Override public String name() { return "s2"; }
                        @Override public void execute(String id) throws Exception {
                            if (step2Tries.incrementAndGet() < 3) {
                                throw new Exception("transient");
                            }
                        }
                        @Override public void compensate(String id) {}
                    }
            );
            assert orch1.executeSaga("saga-ok", okSteps) == SagaStatus.COMPLETED;
            assert step2Tries.get() == 3;
            // Idempotent re-execution must not re-run steps
            assert orch1.executeSaga("saga-ok", okSteps) == SagaStatus.COMPLETED;
            assert step1Execs.get() == 1;

            // 2. Mid-compensation crash simulation -> resumePendingSagas MUST skip already-compensated step 2 and only compensate step 1!
            List<String> compTrace = new CopyOnWriteArrayList<>();
            AtomicBoolean crashOnStep1Comp = new AtomicBoolean(true);

            List<SagaStep> crashSteps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "step1"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) {
                            if (crashOnStep1Comp.get()) {
                                throw new SimulatedCrashError("JVM process crash mid-compensation");
                            }
                            compTrace.add("comp-step1");
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step2"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) {
                            compTrace.add("comp-step2");
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step3-fails"; }
                        @Override public void execute(String id) throws Exception {
                            throw new Exception("permanent business failure");
                        }
                        @Override public void compensate(String id) {
                            compTrace.add("comp-step3-MUST-NOT-RUN");
                        }
                    }
            );

            try {
                orch1.executeSaga("saga-crash", crashSteps);
                throw new AssertionError("expected SimulatedCrashError");
            } catch (SimulatedCrashError expected) {
                // Step 2 already compensated and persisted; Step 1 crashed before compensating!
            }
            assert compTrace.equals(List.of("comp-step2")) : "unexpected pre-crash trace: " + compTrace;

            // Restart a fresh SagaOrchestrator on the same logPath and recover!
            crashOnStep1Comp.set(false);
            SagaOrchestrator orchRecovered = new SagaOrchestrator(sagaLog, 1);
            Map<String, SagaStatus> resumed = orchRecovered.resumePendingSagas(Map.of(
                    "saga-ok", okSteps,
                    "saga-crash", crashSteps
            ));
            assert resumed.equals(Map.of("saga-crash", SagaStatus.COMPENSATED)) : "unexpected resumed map: " + resumed;
            assert orchRecovered.getStatus("saga-crash") == SagaStatus.COMPENSATED;
            assert orchRecovered.getStatus("saga-ok") == SagaStatus.COMPLETED;
            // Verify step 2 was NOT compensated a second time and step 3 was NEVER compensated!
            assert compTrace.equals(List.of("comp-step2", "comp-step1")) : "duplicate or wrong order compensation: " + compTrace;
        } finally {
            Files.deleteIfExists(sagaLog);
            Files.deleteIfExists(tmpDir);
        }
    }

    private static final class SimulatedCrashError extends Error {
        SimulatedCrashError(String msg) {
            super(msg);
        }
    }
}
