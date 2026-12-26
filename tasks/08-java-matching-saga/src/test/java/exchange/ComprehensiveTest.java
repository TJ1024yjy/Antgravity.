package exchange;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class ComprehensiveTest {
    public static void main(String[] args) throws Exception {
        testOrderTypesPriceImprovementStpAndModify();
        testSlowListenerIsolation();
        testHighThroughputAndConservation();
        testWalReplayParity();
        testSagaRetryCompensationAndCrashRecovery();
        System.out.println("COMPREHENSIVE_OK: all Task 08 tests passed");
    }

    private static void testOrderTypesPriceImprovementStpAndModify() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("BTC-USD");
            e.deposit("alice", "USD", 10_000);
            e.deposit("bob", "BTC", 20);
            e.deposit("bob", "USD", 10_000);
            e.deposit("carol", "USD", 10_000);

            // Sell resting at 100
            assert e.submitOrder(new OrderRequest("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE)).status() == OrderStatus.OPEN;

            // Price improvement refund: buy limit 105 matches ask at 100 -> refund (105-100)*2 = 10
            OrderResult b1 = e.submitOrder(new OrderRequest("b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 2, StpMode.NONE));
            assert b1.status() == OrderStatus.FILLED;
            assert b1.trades().get(0).priceTicks() == 100;
            assert e.getBalance("alice", "USD").available() == 9_800 && e.getBalance("alice", "USD").reserved() == 0;
            assert e.getBalance("alice", "BTC").available() == 2;

            // POST_ONLY crossing rejected
            assert e.submitOrder(new OrderRequest("po1", "alice", "BTC-USD", Side.BUY, OrderType.POST_ONLY, 100, 1, StpMode.NONE)).status() == OrderStatus.REJECTED;
            // POST_ONLY non-crossing accepted
            assert e.submitOrder(new OrderRequest("po2", "alice", "BTC-USD", Side.BUY, OrderType.POST_ONLY, 90, 1, StpMode.NONE)).status() == OrderStatus.OPEN;

            // FOK insufficient liquidity rejected without touching book
            assert e.submitOrder(new OrderRequest("fok1", "carol", "BTC-USD", Side.BUY, OrderType.FOK, 100, 10, StpMode.NONE)).status() == OrderStatus.REJECTED;
            assert e.getOrderBook("BTC-USD", 5).asks().get(0).totalQuantity() == 3;

            // IOC partial fill cancels remainder
            OrderResult ioc = e.submitOrder(new OrderRequest("ioc1", "carol", "BTC-USD", Side.BUY, OrderType.IOC, 100, 5, StpMode.NONE));
            assert ioc.status() == OrderStatus.PARTIAL && ioc.filledQty() == 3 && ioc.remainingQty() == 2;
            assert e.getBalance("carol", "USD").reserved() == 0;

            // STP CANCEL_NEWEST & CANCEL_OLDEST
            e.submitOrder(new OrderRequest("bs1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 2, StpMode.NONE));
            OrderResult stpNew = e.submitOrder(new OrderRequest("bb1", "bob", "BTC-USD", Side.BUY, OrderType.LIMIT, 100, 2, StpMode.CANCEL_NEWEST));
            assert stpNew.status() == OrderStatus.CANCELED;
            assert e.getOrderBook("BTC-USD", 5).asks().get(0).totalQuantity() == 2;

            OrderResult stpOld = e.submitOrder(new OrderRequest("bb2", "bob", "BTC-USD", Side.BUY, OrderType.LIMIT, 100, 2, StpMode.CANCEL_OLDEST));
            assert stpOld.status() == OrderStatus.OPEN;
            assert e.getOrderBook("BTC-USD", 5).asks().isEmpty();

            // MARKET BUY
            e.submitOrder(new OrderRequest("ms1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 120, 2, StpMode.NONE));
            OrderResult mkt = e.submitOrder(new OrderRequest("mb1", "carol", "BTC-USD", Side.BUY, OrderType.MARKET, 0, 5, StpMode.NONE));
            assert mkt.status() == OrderStatus.PARTIAL && mkt.filledQty() == 2;

            // modifyOrder: reduce keeps time priority; price change/qty increase loses priority
            e.cancelOrder("BTC-USD", "bb2");
            e.cancelOrder("BTC-USD", "po2");
            e.submitOrder(new OrderRequest("q1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 80, 5, StpMode.NONE));
            e.submitOrder(new OrderRequest("q2", "carol", "BTC-USD", Side.BUY, OrderType.LIMIT, 80, 5, StpMode.NONE));
            assert e.modifyOrder("BTC-USD", "q1", 80, 3).status() == OrderStatus.OPEN;
            // Qty increase beyond balance rejected keeping original q1 intact
            assert e.modifyOrder("BTC-USD", "q1", 80, 1_000_000).status() == OrderStatus.REJECTED;
            assert e.getOrderBook("BTC-USD", 5).bids().get(0).totalQuantity() == 8;
            OrderResult hit = e.submitOrder(new OrderRequest("s-prio", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 80, 3, StpMode.NONE));
            assert hit.trades().get(0).buyOrderId().equals("q1") : "reduce must keep FIFO priority, got " + hit.trades().get(0).buyOrderId();
            // Now test qty increase moves to tail behind q3
            e.submitOrder(new OrderRequest("q3", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 80, 2, StpMode.NONE));
            assert e.modifyOrder("BTC-USD", "q2", 80, 6).status() == OrderStatus.OPEN;
            OrderResult hit2 = e.submitOrder(new OrderRequest("s-prio2", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 80, 2, StpMode.NONE));
            assert hit2.trades().get(0).buyOrderId().equals("q3") : "qty increase must move to tail, got " + hit2.trades().get(0).buyOrderId();
        }
    }

    private static void testSlowListenerIsolation() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("SLOW-USD");
            e.setTradeListener("SLOW-USD", tr -> {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ignored) {
                }
            });
            e.deposit("maker", "SLOW", 100);
            e.deposit("taker", "USD", 1_000_000);
            for (int i = 0; i < 20; i++) {
                e.submitOrder(new OrderRequest("sl-s-" + i, "maker", "SLOW-USD", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
            }

            String[] fastSyms = {"FAST1-USD", "FAST2-USD", "FAST3-USD", "FAST4-USD"};
            for (String s : fastSyms) {
                e.registerSymbol(s);
                String base = s.split("-")[0];
                e.deposit("fmaker", base, 100_000);
                e.deposit("ftaker", "USD", 100_000_000);
            }

            ExecutorService pool = Executors.newFixedThreadPool(6);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> slowFuts = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                int id = i;
                slowFuts.add(pool.submit(() -> {
                    start.await();
                    for (int k = 0; k < 5; k++) {
                        e.submitOrder(new OrderRequest("sl-b-" + id + "-" + k, "taker", "SLOW-USD", Side.BUY, OrderType.IOC, 100, 1, StpMode.NONE));
                    }
                    return null;
                }));
            }
            start.countDown();
            Thread.sleep(20);

            long t0 = System.nanoTime();
            List<Future<?>> fastFuts = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                String sym = fastSyms[i];
                fastFuts.add(pool.submit(() -> {
                    for (int k = 0; k < 200; k++) {
                        e.submitOrder(new OrderRequest(sym + "-o-" + k, "ftaker", sym, Side.BUY, OrderType.LIMIT, 10, 1, StpMode.NONE));
                    }
                }));
            }
            for (Future<?> f : fastFuts) {
                f.get();
            }
            long fastMs = (System.nanoTime() - t0) / 1_000_000L;
            for (Future<?> f : slowFuts) {
                f.get();
            }
            pool.shutdown();
            assert fastMs < 300 : "FAST symbols blocked by SLOW-USD: " + fastMs + "ms";
        }
    }

    private static void testHighThroughputAndConservation() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            int syms = 8;
            int users = 8;
            for (int s = 0; s < syms; s++) {
                e.registerSymbol("SYM" + s + "-USD");
            }
            long usdPerUser = 10_000_000L;
            long basePerUser = 100_000L;
            for (int u = 0; u < users; u++) {
                e.deposit("u" + u, "USD", usdPerUser);
                for (int s = 0; s < syms; s++) {
                    e.deposit("u" + u, "SYM" + s, basePerUser);
                }
            }

            ExecutorService pool = Executors.newFixedThreadPool(8);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futs = new ArrayList<>();
            int ordersPerThread = 3_000;
            long t0 = System.nanoTime();
            for (int t = 0; t < 8; t++) {
                int tid = t;
                futs.add(pool.submit(() -> {
                    Random rnd = new Random(100 + tid);
                    start.await();
                    String sym = "SYM" + tid + "-USD";
                    for (int i = 0; i < ordersPerThread; i++) {
                        String oid = "o-" + tid + "-" + i;
                        String uid = "u" + rnd.nextInt(users);
                        Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
                        OrderType type = (i % 4 == 0) ? OrderType.IOC : OrderType.LIMIT;
                        long price = 95 + rnd.nextInt(11);
                        e.submitOrder(new OrderRequest(oid, uid, sym, side, type, price, 1 + rnd.nextInt(3), StpMode.NONE));
                        if (i % 5 == 0) {
                            e.cancelOrder(sym, "o-" + tid + "-" + (i - 1));
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futs) {
                f.get();
            }
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            pool.shutdown();

            assert elapsedMs < 2000 : "throughput SLA exceeded: " + elapsedMs + "ms";

            long totalUsd = 0;
            for (int u = 0; u < users; u++) {
                BalanceSnapshot b = e.getBalance("u" + u, "USD");
                assert b.available() >= 0 && b.reserved() >= 0;
                totalUsd += b.available() + b.reserved();
            }
            assert totalUsd == usdPerUser * users : "USD not conserved!";
            for (int s = 0; s < syms; s++) {
                long totalBase = 0;
                for (int u = 0; u < users; u++) {
                    BalanceSnapshot b = e.getBalance("u" + u, "SYM" + s);
                    assert b.available() >= 0 && b.reserved() >= 0;
                    totalBase += b.available() + b.reserved();
                }
                assert totalBase == basePerUser * users : "SYM" + s + " not conserved!";
            }
        }
    }

    private static void testWalReplayParity() throws Exception {
        Path wal = Files.createTempFile("match-wal-", ".log");
        String digest1;
        OrderBookSnapshot book1;
        BalanceSnapshot aliceUsd1;
        try (MatchingEngine e1 = new MatchingEngine(wal)) {
            e1.registerSymbol("ETH-USD");
            e1.deposit("alice", "USD", 50_000);
            e1.deposit("bob", "ETH", 50);
            e1.submitOrder(new OrderRequest("s1", "bob", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 10, StpMode.NONE));
            e1.submitOrder(new OrderRequest("b1", "alice", "ETH-USD", Side.BUY, OrderType.LIMIT, 105, 4, StpMode.NONE));
            e1.modifyOrder("ETH-USD", "s1", 100, 4);
            e1.submitOrder(new OrderRequest("b2", "alice", "ETH-USD", Side.BUY, OrderType.LIMIT, 95, 3, StpMode.NONE));
            e1.cancelOrder("ETH-USD", "b2");
            digest1 = e1.getStateDigest();
            book1 = e1.getOrderBook("ETH-USD", 10);
            aliceUsd1 = e1.getBalance("alice", "USD");
        }
        try (MatchingEngine e2 = new MatchingEngine(wal)) {
            assert e2.getStateDigest().equals(digest1) : "WAL digest mismatch!";
            assert e2.getOrderBook("ETH-USD", 10).equals(book1) : "WAL book mismatch!";
            assert e2.getBalance("alice", "USD").equals(aliceUsd1) : "WAL balance mismatch!";
        } finally {
            Files.deleteIfExists(wal);
        }
    }

    private static void testSagaRetryCompensationAndCrashRecovery() throws Exception {
        Path log = Files.createTempFile("saga-log-", ".log");
        try {
            AtomicInteger s1Exec = new AtomicInteger();
            AtomicInteger s1Comp = new AtomicInteger();
            AtomicInteger s2Comp = new AtomicInteger();
            AtomicBoolean crashOnS2Comp = new AtomicBoolean(true);

            List<SagaStep> steps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "step1"; }
                        @Override public void execute(String id) {
                            if (s1Exec.incrementAndGet() == 1) throw new RuntimeException("transient");
                        }
                        @Override public void compensate(String id) { s1Comp.incrementAndGet(); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step2"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) {
                            s2Comp.incrementAndGet();
                            if (crashOnS2Comp.getAndSet(false)) {
                                throw new AssertionError("simulated process crash");
                            }
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step3"; }
                        @Override public void execute(String id) { throw new RuntimeException("permanent"); }
                        @Override public void compensate(String id) {}
                    }
            );

            SagaOrchestrator o1 = new SagaOrchestrator(log, 1);
            boolean crashed = false;
            try {
                o1.executeSaga("saga-crash", steps);
            } catch (AssertionError e) {
                crashed = true;
            }
            assert crashed;
            assert s2Comp.get() == 1 && s1Comp.get() == 0;

            // Restart orchestrator and resume pending saga
            SagaOrchestrator o2 = new SagaOrchestrator(log, 1);
            Map<String, SagaStatus> resumed = o2.resumePendingSagas(Map.of("saga-crash", steps));
            assert resumed.get("saga-crash") == SagaStatus.COMPENSATED;
            assert s2Comp.get() == 2 && s1Comp.get() == 1;

            // Now simulate crash AFTER step2 already compensated
            AtomicInteger aComp = new AtomicInteger();
            AtomicInteger bComp = new AtomicInteger();
            AtomicBoolean crashOnA = new AtomicBoolean(true);
            List<SagaStep> steps2 = List.of(
                    new SagaStep() {
                        @Override public String name() { return "A"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) {
                            aComp.incrementAndGet();
                            if (crashOnA.getAndSet(false)) {
                                throw new AssertionError("crash on A comp");
                            }
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "B"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) { bComp.incrementAndGet(); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "C"; }
                        @Override public void execute(String id) { throw new RuntimeException("fail C"); }
                        @Override public void compensate(String id) {}
                    }
            );
            try {
                o2.executeSaga("saga-half", steps2);
            } catch (AssertionError ignored) {
            }
            assert bComp.get() == 1 && aComp.get() == 1;

            SagaOrchestrator o3 = new SagaOrchestrator(log, 1);
            Map<String, SagaStatus> res2 = o3.resumePendingSagas(Map.of("saga-half", steps2));
            assert res2.get("saga-half") == SagaStatus.COMPENSATED;
            assert bComp.get() == 1 : "B must NOT be compensated twice!";
            assert aComp.get() == 2 : "A must complete compensation on resume!";
            // Idempotent executeSaga after terminal state
            assert o3.executeSaga("saga-half", steps2) == SagaStatus.COMPENSATED;
            assert bComp.get() == 1 && aComp.get() == 2;
        } finally {
            Files.deleteIfExists(log);
        }
    }
}
