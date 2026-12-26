package exchange;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Comprehensive hardening tests for the matching engine and saga orchestrator. */
public class HardeningTest {
    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }

    private static OrderRequest order(String id, String user, String sym, Side side,
                                      OrderType type, long price, long qty, StpMode stp) {
        return new OrderRequest(id, user, sym, side, type, price, qty, stp);
    }

    private static SagaStep step(String name, boolean fail, List<String> log) {
        return new SagaStep() {
            @Override public String name() { return name; }
            @Override public void execute(String id) throws Exception {
                log.add("exec:" + name);
                if (fail) {
                    throw new Exception("fail");
                }
            }
            @Override public void compensate(String id) { log.add("comp:" + name); }
        };
    }

    public static void main(String[] args) throws Exception {
        testMatchingAndPriceImprovement();
        testOrderTypes();
        testStp();
        testModifyPriority();
        testSlowListenerIsolation();
        testHighThroughputAndConservation();
        testWalDeterministicReplay();
        testSagaRetryCompensationAndCrashRecovery();
        System.out.println("HARDENING_OK: all 8 scenarios passed");
    }

    private static void testMatchingAndPriceImprovement() {
        try (MatchingEngine eng = new MatchingEngine()) {
            eng.registerSymbol("BTC-USD");
            eng.deposit("alice", "USD", 1_000_000);
            eng.deposit("bob", "BTC", 100);
            eng.deposit("carol", "BTC", 100);
            eng.deposit("dave", "USD", 1_000_000);
            eng.deposit("dave", "BTC", 10);

            // Time priority at equal price: bob before carol
            check(eng.submitOrder(order("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT,
                    100, 3, StpMode.NONE)).status() == OrderStatus.OPEN, "sell open");
            check(eng.submitOrder(order("s2", "carol", "BTC-USD", Side.SELL, OrderType.LIMIT,
                    100, 2, StpMode.NONE)).status() == OrderStatus.OPEN, "sell2 open");
            check(eng.submitOrder(order("s3", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT,
                    90, 1, StpMode.NONE)).status() == OrderStatus.OPEN, "better sell open");

            // Price improvement: buy @105 hits s3 @90 first, then s1 @100
            OrderResult r = eng.submitOrder(order("b1", "alice", "BTC-USD", Side.BUY,
                    OrderType.LIMIT, 105, 4, StpMode.NONE));
            check(r.status() == OrderStatus.FILLED && r.filledQty() == 4, "buy filled");
            check(r.trades().size() == 2, "two maker fills");
            check(r.trades().get(0).priceTicks() == 90 && r.trades().get(1).priceTicks() == 100,
                    "price-time priority and maker price");
            // alice reserved 105*4=420, actual cost 90*1 + 100*3 = 390 -> 30 refunded
            check(eng.getBalance("alice", "USD").available() == 1_000_000 - 390,
                    "price improvement refund");
            check(eng.getBalance("alice", "USD").reserved() == 0, "buyer reserve released");
            check(eng.getBalance("alice", "BTC").available() == 4, "buyer received base");
            check(eng.getBalance("bob", "USD").available() == 90 + 300, "seller proceeds");
            check(eng.getBalance("bob", "BTC").reserved() == 0, "seller reserve released");

            // Market buy consumes best ask first (carol @100), then dave @110
            eng.submitOrder(order("s4", "dave", "BTC-USD", Side.SELL, OrderType.LIMIT, 110, 2, StpMode.NONE));
            OrderResult mb = eng.submitOrder(order("mb", "alice", "BTC-USD", Side.BUY,
                    OrderType.MARKET, 0, 2, StpMode.NONE));
            check(mb.status() == OrderStatus.FILLED && mb.trades().get(0).priceTicks() == 100,
                    "market buy at maker price");
            check(eng.getBalance("alice", "USD").available() == 1_000_000 - 390 - 200,
                    "market buy cost");
            OrderResult mb2 = eng.submitOrder(order("mb2", "alice", "BTC-USD", Side.BUY,
                    OrderType.MARKET, 0, 2, StpMode.NONE));
            check(mb2.status() == OrderStatus.FILLED && !mb2.trades().isEmpty() &&
                    mb2.trades().get(0).priceTicks() == 110,
                    "market buy second level: " + mb2);
            check(eng.getBalance("alice", "USD").available() == 1_000_000 - 390 - 200 - 220,
                    "market buy total cost");
            check(eng.getBalance("alice", "USD").reserved() == 0, "market buy no lingering reserve");
            check(eng.getBalance("dave", "BTC").reserved() == 0, "dave base released");
            check(eng.getBalance("dave", "USD").available() == 1_000_000 + 220, "dave proceeds");
        }
    }

    private static void testOrderTypes() {
        try (MatchingEngine eng = new MatchingEngine()) {
            eng.registerSymbol("ETH-USD");
            eng.deposit("a", "USD", 100_000);
            eng.deposit("b", "ETH", 100);
            eng.submitOrder(order("s1", "b", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 10, StpMode.NONE));
            eng.submitOrder(order("s2", "b", "ETH-USD", Side.SELL, OrderType.LIMIT, 105, 5, StpMode.NONE));

            // FOK requiring 12: available (10 @100 + 5 @105) >= 12 -> atomic fill
            OrderResult fok = eng.submitOrder(order("f1", "a", "ETH-USD", Side.BUY,
                    OrderType.FOK, 105, 12, StpMode.NONE));
            check(fok.status() == OrderStatus.FILLED && fok.trades().size() == 2, "FOK fill");
            check(eng.getOrderBook("ETH-USD", 5).asks().size() == 1 &&
                    eng.getOrderBook("ETH-USD", 5).asks().get(0).totalQuantity() == 3,
                    "FOK left remaining maker intact");

            // FOK requiring more than depth -> REJECTED, book untouched
            OrderResult badFok = eng.submitOrder(order("f2", "a", "ETH-USD", Side.BUY,
                    OrderType.FOK, 105, 4, StpMode.NONE));
            check(badFok.status() == OrderStatus.REJECTED, "FOK reject");
            check(eng.getOrderBook("ETH-USD", 5).asks().get(0).totalQuantity() == 3,
                    "FOK reject did not touch book");
            check(eng.getBalance("a", "USD").reserved() == 0, "FOK reject did not freeze");

            // POST_ONLY crossing -> REJECTED; non-crossing -> OPEN
            check(eng.submitOrder(order("p1", "a", "ETH-USD", Side.BUY, OrderType.POST_ONLY,
                    105, 1, StpMode.NONE)).status() == OrderStatus.REJECTED, "POST_ONLY crossing");
            check(eng.submitOrder(order("p2", "a", "ETH-USD", Side.BUY, OrderType.POST_ONLY,
                    90, 1, StpMode.NONE)).status() == OrderStatus.OPEN, "POST_ONLY passive");

            // IOC partial fill, remainder canceled & unfrozen
            long beforeAvail = eng.getBalance("a", "USD").available();
            OrderResult ioc = eng.submitOrder(order("i1", "a", "ETH-USD", Side.BUY,
                    OrderType.IOC, 105, 5, StpMode.NONE));
            check(ioc.status() == OrderStatus.PARTIAL && ioc.filledQty() == 3, "IOC partial");
            check(eng.getBalance("a", "USD").available() == beforeAvail - 315,
                    "IOC unfreeze remainder");
            check(eng.getBalance("a", "USD").reserved() == 90, "only POST_ONLY reserve remains");
            check(eng.cancelOrder("ETH-USD", "p2"), "cancel passive order");
            check(eng.getBalance("a", "USD").reserved() == 0, "cancel unfreezes");

            // MARKET with insufficient depth: fills what it can and cancels remainder
            OrderResult m = eng.submitOrder(order("m1", "a", "ETH-USD", Side.BUY,
                    OrderType.MARKET, 0, 10, StpMode.NONE));
            check(m.status() == OrderStatus.CANCELED && m.filledQty() == 0, "empty market canceled");
        }
    }

    private static void testStp() {
        try (MatchingEngine eng = new MatchingEngine()) {
            eng.registerSymbol("SOL-USD");
            eng.deposit("u", "USD", 100_000);
            eng.deposit("u", "SOL", 100);
            eng.deposit("v", "SOL", 100);
            eng.submitOrder(order("s1", "u", "SOL-USD", Side.SELL, OrderType.LIMIT, 101, 2, StpMode.NONE));
            eng.submitOrder(order("s2", "v", "SOL-USD", Side.SELL, OrderType.LIMIT, 100, 3, StpMode.NONE));

            // CANCEL_NEWEST: best ask is v@100, then own s1@101 stops the taker
            OrderResult r = eng.submitOrder(order("b1", "u", "SOL-USD", Side.BUY,
                    OrderType.LIMIT, 102, 5, StpMode.CANCEL_NEWEST));
            check(r.filledQty() == 3 && r.trades().size() == 1, "CANCEL_NEWEST crossed v only: " + r);
            check(r.status() == OrderStatus.PARTIAL, "CANCEL_NEWEST partial");
            check(eng.getOrderBook("SOL-USD", 5).asks().stream()
                    .anyMatch(l -> l.priceTicks() == 101), "own resting order preserved");
            check(eng.getBalance("u", "USD").reserved() == 0, "CANCEL_NEWEST unfreeze");

            // CANCEL_OLDEST: v@100 better than own u@101; put own at 100 to force STP first
            eng.cancelOrder("SOL-USD", "s1");
            eng.submitOrder(order("s4", "v", "SOL-USD", Side.SELL, OrderType.LIMIT, 99, 3, StpMode.NONE));
            eng.submitOrder(order("s3", "u", "SOL-USD", Side.SELL, OrderType.LIMIT, 100, 2, StpMode.NONE));
            OrderResult r2 = eng.submitOrder(order("b2", "u", "SOL-USD", Side.BUY,
                    OrderType.LIMIT, 102, 5, StpMode.CANCEL_OLDEST));
            check(r2.filledQty() == 3 && r2.status() == OrderStatus.PARTIAL,
                    "CANCEL_OLDEST skip own: " + r2);
            check(eng.getOrderBook("SOL-USD", 5).asks().isEmpty(), "own oldest order removed");
        }
    }

    private static void testModifyPriority() {
        try (MatchingEngine eng = new MatchingEngine()) {
            eng.registerSymbol("XRP-USD");
            eng.deposit("m", "USD", 100_000);
            eng.deposit("n", "XRP", 100);
            eng.submitOrder(order("m1", "m", "XRP-USD", Side.BUY, OrderType.LIMIT, 100, 10, StpMode.NONE));
            eng.submitOrder(order("m2", "m", "XRP-USD", Side.BUY, OrderType.LIMIT, 100, 5, StpMode.NONE));
            // Reduce m1 without losing time priority
            OrderResult red = eng.modifyOrder("XRP-USD", "m1", 100, 4);
            check(red.status() == OrderStatus.OPEN && red.remainingQty() == 4, "reduce quantity");
            check(eng.getBalance("m", "USD").reserved() == 900, "surplus reserve released");

            // Price change loses priority: m2 now ahead of m1 at same price
            OrderResult mod = eng.modifyOrder("XRP-USD", "m1", 100, 10);
            check(mod.status() == OrderStatus.OPEN, "re-queue");
            OrderResult hit = eng.submitOrder(order("s1", "n", "XRP-USD", Side.SELL,
                    OrderType.LIMIT, 100, 6, StpMode.NONE));
            check(hit.trades().get(0).buyOrderId().equals("m2"), "time priority moved to tail");
            check(eng.modifyOrder("XRP-USD", "missing", 100, 1).status() == OrderStatus.REJECTED,
                    "modify missing rejected");
        }
    }

    private static void testSlowListenerIsolation() throws Exception {
        try (MatchingEngine eng = new MatchingEngine()) {
            eng.registerSymbol("SLOW-USD");
            for (int i = 1; i <= 4; i++) {
                eng.registerSymbol("FAST" + i + "-USD");
                eng.deposit("fast" + i, "USD", 1_000_000);
                eng.deposit("maker" + i, "FAST" + i, 10_000);
                eng.submitOrder(order("seed-fast-" + i, "maker" + i, "FAST" + i + "-USD",
                        Side.SELL, OrderType.LIMIT, 100, 10_000, StpMode.NONE));
            }
            eng.deposit("slowBuyer", "USD", 10_000_000);
            eng.deposit("slowSeller", "SLOW", 10_000_000);
            eng.submitOrder(order("seed-slow", "slowSeller", "SLOW-USD",
                    Side.SELL, OrderType.LIMIT, 100, 10_000, StpMode.NONE));
            eng.setTradeListener("SLOW-USD", t -> {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
            CountDownLatch start = new CountDownLatch(1);
            Thread slow = new Thread(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    return;
                }
                for (int i = 0; i < 6; i++) {
                    eng.submitOrder(order("slow-" + i, "slowBuyer", "SLOW-USD",
                            Side.BUY, OrderType.IOC, 100, 10, StpMode.NONE));
                }
            });
            slow.start();
            start.countDown();
            Thread.sleep(20); // let SLOW-USD enter its slow listener

            long t0 = System.nanoTime();
            ExecutorService pool = Executors.newFixedThreadPool(4);
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 1; i <= 4; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    for (int j = 0; j < 200; j++) {
                        eng.submitOrder(order("f" + idx + "-" + j, "fast" + idx,
                                "FAST" + idx + "-USD", Side.BUY, OrderType.IOC,
                                100, 1, StpMode.NONE));
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
            pool.shutdown();
            long ms = (System.nanoTime() - t0) / 1_000_000;
            slow.join(10_000);
            check(ms < 300, "slow listener blocked fast symbols: " + ms + "ms");
        }
    }

    private static void testHighThroughputAndConservation() throws Exception {
        long totalDeposit = 0;
        try (MatchingEngine eng = new MatchingEngine()) {
            int threads = 8;
            String[] syms = new String[threads];
            for (int i = 0; i < threads; i++) {
                syms[i] = "SYM" + i + "-USD";
                eng.registerSymbol(syms[i]);
                for (int u = 0; u < threads; u++) {
                    eng.deposit("u" + u, "USD", 5_000_000);
                    eng.deposit("u" + u, "SYM" + i, 5_000_000);
                    totalDeposit += 10_000_000;
                }
            }
            long t0 = System.nanoTime();
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    String sym = syms[tid];
                    long seq = 0;
                    for (int j = 0; j < 3_100; j++) {
                        String uid = "u" + ((tid + j) % threads);
                        String oid = "h" + tid + "-" + (seq++);
                        if (j % 17 == 0) {
                            eng.cancelOrder(sym, oid);
                            continue;
                        }
                        Side side = (j % 2 == 0) ? Side.BUY : Side.SELL;
                        OrderType type = (j % 5 == 0) ? OrderType.IOC : OrderType.LIMIT;
                        long price = 100 + (j % 7);
                        eng.submitOrder(order(oid, uid, sym, side, type, price, 1 + (j % 3),
                                StpMode.NONE));
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get(20, TimeUnit.SECONDS);
            }
            pool.shutdown();
            long ms = (System.nanoTime() - t0) / 1_000_000;
            check(ms < 2000, "throughput SLA violated: " + ms + "ms");
            long sum = 0;
            for (int u = 0; u < threads; u++) {
                BalanceSnapshot usd = eng.getBalance("u" + u, "USD");
                check(usd.available() >= 0 && usd.reserved() >= 0, "negative USD balance");
                sum += usd.available() + usd.reserved();
                for (int i = 0; i < threads; i++) {
                    BalanceSnapshot b = eng.getBalance("u" + u, "SYM" + i);
                    check(b.available() >= 0 && b.reserved() >= 0, "negative asset balance");
                    sum += b.available() + b.reserved();
                }
            }
            check(sum == totalDeposit, "asset conservation: " + sum + " != " + totalDeposit);
        }
    }

    private static void testWalDeterministicReplay() throws Exception {
        Path wal = Files.createTempFile("match-wal-", ".log");
        Files.delete(wal);
        try {
            String digestBefore;
            BalanceSnapshot aliceUsdBefore, bobBtcBefore, carolBtcBefore;
            OrderBookSnapshot bookBefore;
            try (MatchingEngine eng = new MatchingEngine(wal)) {
                eng.registerSymbol("BTC-USD");
                eng.deposit("alice", "USD", 500_000);
                eng.deposit("bob", "BTC", 50);
                eng.deposit("carol", "BTC", 50);
                AtomicInteger listenerFires = new AtomicInteger();
                eng.setTradeListener("BTC-USD", t -> listenerFires.incrementAndGet());
                eng.submitOrder(order("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 10, StpMode.NONE));
                eng.submitOrder(order("s2", "carol", "BTC-USD", Side.SELL, OrderType.LIMIT, 101, 5, StpMode.NONE));
                eng.submitOrder(order("b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 8, StpMode.NONE));
                eng.modifyOrder("BTC-USD", "b1", 102, 2);
                eng.cancelOrder("BTC-USD", "s2");
                eng.submitOrder(order("b2", "alice", "BTC-USD", Side.BUY, OrderType.IOC, 101, 4, StpMode.NONE));
                digestBefore = eng.getStateDigest();
                aliceUsdBefore = eng.getBalance("alice", "USD");
                bobBtcBefore = eng.getBalance("bob", "BTC");
                carolBtcBefore = eng.getBalance("carol", "BTC");
                bookBefore = eng.getOrderBook("BTC-USD", 5);
            }
            try (MatchingEngine replayed = new MatchingEngine(wal)) {
                check(replayed.getStateDigest().equals(digestBefore), "WAL digest mismatch");
                check(replayed.getBalance("alice", "USD").equals(aliceUsdBefore), "WAL alice mismatch");
                check(replayed.getBalance("bob", "BTC").equals(bobBtcBefore), "WAL bob mismatch");
                check(replayed.getBalance("carol", "BTC").equals(carolBtcBefore), "WAL carol mismatch");
                check(replayed.getOrderBook("BTC-USD", 5).equals(bookBefore), "WAL book mismatch");
                // Further trading after replay keeps deterministic trade ids
                check(replayed.submitOrder(order("b3", "alice", "BTC-USD", Side.BUY,
                        OrderType.IOC, 100, 1, StpMode.NONE)).status() == OrderStatus.CANCELED,
                        "post-replay determinism");
            }
        } finally {
            Files.deleteIfExists(wal);
        }
    }

    private static void testSagaRetryCompensationAndCrashRecovery() throws Exception {
        // 1. Bounded retry then success
        try (SagaOrchestrator o = new SagaOrchestrator(null, 2)) {
            AtomicInteger tries = new AtomicInteger();
            SagaStep flaky = new SagaStep() {
                @Override public String name() { return "flaky"; }
                @Override public void execute(String id) throws Exception {
                    if (tries.incrementAndGet() < 3) {
                        throw new Exception("transient");
                    }
                }
                @Override public void compensate(String id) {}
            };
            check(o.executeSaga("s1", List.of(flaky)) == SagaStatus.COMPLETED, "retry succeeded");
            check(tries.get() == 3, "total attempts = 1 + maxRetries");
        }

        // 2. Reverse compensation + idempotency
        try (SagaOrchestrator o = new SagaOrchestrator(null, 1)) {
            List<String> log = new ArrayList<>();
            List<SagaStep> steps = List.of(step("A", false, log), step("B", false, log),
                    step("C", true, log));
            check(o.executeSaga("s2", steps) == SagaStatus.COMPENSATED, "compensated");
            check(log.equals(List.of("exec:A", "exec:B", "exec:C", "exec:C",
                    "comp:B", "comp:A")), "strict reverse compensation: " + log);
            log.clear();
            check(o.executeSaga("s2", steps) == SagaStatus.COMPENSATED, "terminal idempotency");
            check(log.isEmpty(), "terminal saga did not re-execute");
        }

        // 3. Crash mid-compensation and resume from durable log
        Path log = Files.createTempFile("saga-log-", ".log");
        Files.delete(log);
        try {
            AtomicInteger compA = new AtomicInteger();
            AtomicInteger compB = new AtomicInteger();
            AtomicBoolean crashA = new AtomicBoolean(true);
            List<SagaStep> sagaSteps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "A"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) {
                            compA.incrementAndGet();
                            if (crashA.compareAndSet(true, false)) {
                                throw new RuntimeException("CRASH");
                            }
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "B"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) {
                            compB.incrementAndGet();
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "C"; }
                        @Override public void execute(String id) throws Exception {
                            throw new Exception("fail C");
                        }
                        @Override public void compensate(String id) {}
                    }
            );
            SagaOrchestrator first = new SagaOrchestrator(log, 0);
            try {
                first.executeSaga("crash-saga", sagaSteps);
            } catch (RuntimeException ignored) {
                // simulated process abort during A's compensation
            }
            first.close();
            check(compB.get() == 1 && compA.get() == 1, "B compensated, A crashed");
            SagaOrchestrator resumed = new SagaOrchestrator(log, 0);
            check(resumed.getStatus("crash-saga") == SagaStatus.COMPENSATING,
                    "persisted COMPENSATING status");
            Map<String, SagaStatus> out = resumed.resumePendingSagas(
                    Map.of("crash-saga", sagaSteps));
            check(out.get("crash-saga") == SagaStatus.COMPENSATED, "resume completed");
            check(compA.get() == 2 && compB.get() == 1, "only unfinished compensation re-ran");
            resumed.close();
        } finally {
            Files.deleteIfExists(log);
        }
    }
}
