package exchange;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class SelfTest {
    public static void main(String[] args) throws Exception {
        testMatchingTypesAndAccounting();
        testStpAndModify();
        testSlowListenerIsolation();
        testThroughputAndConservation();
        testWalReplay();
        testSagaRetriesAndCrashRecovery();
        System.out.println("SELFTEST_OK: Task 08 all self tests passed");
    }

    static OrderRequest req(String id, String user, String sym, Side side, OrderType t, long p, long q, StpMode stp) {
        return new OrderRequest(id, user, sym, side, t, p, q, stp);
    }

    static void testMatchingTypesAndAccounting() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("BTC-USD");
            e.deposit("alice", "USD", 100_000);
            e.deposit("bob", "BTC", 100);

            // Price priority + maker price + price improvement refund.
            e.submitOrder(req("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            e.submitOrder(req("s2", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 101, 5, StpMode.NONE));
            OrderResult r = e.submitOrder(req("b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 6, StpMode.NONE));
            assert r.status() == OrderStatus.FILLED && r.filledQty() == 6 && r.remainingQty() == 0;
            // All 6 filled at maker price 100 (5) and 101 (1).
            assert r.trades().size() == 2 && r.trades().get(0).priceTicks() == 100 && r.trades().get(1).priceTicks() == 101;
            // Cost = 5*100 + 1*101 = 601. Available = 100000 - 601 = 99399. Reserved = 0.
            BalanceSnapshot bs = e.getBalance("alice", "USD");
            assert bs.available() == 99399 && bs.reserved() == 0 : "price improvement accounting wrong: " + bs;
            assert e.getBalance("alice", "BTC").available() == 6;
            assert e.getBalance("bob", "USD").available() == 601;
            assert e.getBalance("bob", "BTC").reserved() == 4 && e.getBalance("bob", "BTC").available() == 90;

            // FOK: insufficient depth -> REJECTED and does not touch maker orders.
            OrderResult fok = e.submitOrder(req("f1", "alice", "BTC-USD", Side.BUY, OrderType.FOK, 101, 10, StpMode.NONE));
            assert fok.status() == OrderStatus.REJECTED && fok.filledQty() == 0;
            assert e.getOrderBook("BTC-USD", 10).asks().size() == 1;
            // FOK exact available -> FILLED.
            OrderResult fokOk = e.submitOrder(req("f2", "alice", "BTC-USD", Side.BUY, OrderType.FOK, 102, 4, StpMode.NONE));
            assert fokOk.status() == OrderStatus.FILLED && fokOk.filledQty() == 4;

            // POST_ONLY: crossing rejected; non-crossing rests.
            e.submitOrder(req("s_po", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 104, 10, StpMode.NONE));
            OrderResult po1 = e.submitOrder(req("p1", "alice", "BTC-USD", Side.BUY, OrderType.POST_ONLY, 105, 2, StpMode.NONE));
            assert po1.status() == OrderStatus.REJECTED;
            e.submitOrder(req("s3", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 120, 5, StpMode.NONE));
            OrderResult po2 = e.submitOrder(req("p2", "alice", "BTC-USD", Side.BUY, OrderType.POST_ONLY, 100, 2, StpMode.NONE));
            assert po2.status() == OrderStatus.OPEN && po2.remainingQty() == 2;
            assert e.cancelOrder("BTC-USD", "p2") && e.getBalance("alice", "USD").reserved() == 0;
            e.cancelOrder("BTC-USD", "s_po");
            e.cancelOrder("BTC-USD", "s3");

            // IOC: partial fill cancels rest and unfreezes.
            e.submitOrder(req("s4", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 130, 2, StpMode.NONE));
            long availBefore = e.getBalance("alice", "USD").available();
            OrderResult ioc = e.submitOrder(req("i1", "alice", "BTC-USD", Side.BUY, OrderType.IOC, 140, 10, StpMode.NONE));
            assert ioc.status() == OrderStatus.PARTIAL && ioc.filledQty() == 2;
            assert e.getBalance("alice", "USD").available() == availBefore - 130 * 2;
            assert e.getBalance("alice", "USD").reserved() == 0;

            // MARKET buy with bounded funds fills up to affordability and cancels remainder.
            e.deposit("carol", "USD", 250);
            e.submitOrder(req("s5", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 120, 10, StpMode.NONE));
            OrderResult mkt = e.submitOrder(req("m1", "carol", "BTC-USD", Side.BUY, OrderType.MARKET, 0, 5, StpMode.NONE));
            assert mkt.status() == OrderStatus.PARTIAL && mkt.filledQty() == 2; // 120*2=240 <= 250, 3rd would exceed 250
            assert e.getBalance("carol", "USD").available() == 10 && e.getBalance("carol", "USD").reserved() == 0;
            assert e.getBalance("carol", "BTC").available() == 2;

            // Insufficient funds -> REJECTED, zero balance change.
            OrderResult poor = e.submitOrder(req("m2", "carol", "BTC-USD", Side.BUY, OrderType.LIMIT, 200, 10, StpMode.NONE));
            assert poor.status() == OrderStatus.REJECTED;
            assert e.getBalance("carol", "USD").available() == 10;
        }
    }

    static void testStpAndModify() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("ETH-USD");
            e.deposit("u1", "USD", 100_000);
            e.deposit("u2", "USD", 100_000);
            e.deposit("u1", "ETH", 1000);
            e.deposit("u2", "ETH", 1000);

            // CANCEL_OLDEST: taker cancels maker self order (unfreezing maker) then matches next maker.
            e.submitOrder(req("m_old", "u1", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            e.submitOrder(req("m_oth", "u2", "ETH-USD", Side.SELL, OrderType.LIMIT, 101, 5, StpMode.NONE));
            long u1EthResBefore = e.getBalance("u1", "ETH").reserved();
            OrderResult rOld = e.submitOrder(req("t_old", "u1", "ETH-USD", Side.BUY, OrderType.LIMIT, 102, 4, StpMode.CANCEL_OLDEST));
            assert rOld.status() == OrderStatus.FILLED && rOld.filledQty() == 4;
            assert e.getBalance("u1", "ETH").reserved() == u1EthResBefore - 5; // m_old (5) cancelled & unfrozen
            assert e.getOrderBook("ETH-USD", 10).asks().size() == 1; // only m_oth remains with 1 left

            // CANCEL_NEWEST: self order at best stops taker remainder; maker stays.
            e.submitOrder(req("m_self", "u2", "ETH-USD", Side.SELL, OrderType.LIMIT, 99, 3, StpMode.NONE));
            // Give u2 USD plenty already; place taker from u2 that hits own ask first then u1's higher asks? best ask is 99 (own).
            OrderResult rNew = e.submitOrder(req("t_new", "u2", "ETH-USD", Side.BUY, OrderType.LIMIT, 120, 5, StpMode.CANCEL_NEWEST));
            assert rNew.status() == OrderStatus.CANCELED && rNew.filledQty() == 0;
            assert e.getBalance("u2", "USD").reserved() == 0;
            assert e.getOrderBook("ETH-USD", 1).asks().get(0).priceTicks() == 99;

            // modifyOrder: quantity decrease keeps FIFO priority (clean isolated book).
            e.registerSymbol("MOD-USD");
            e.deposit("u1", "MOD", 1000);
            e.deposit("u3", "USD", 100_000);
            e.deposit("u3", "MOD", 1000);
            e.submitOrder(req("bA", "u1", "MOD-USD", Side.BUY, OrderType.LIMIT, 150, 10, StpMode.NONE));
            e.submitOrder(req("bB", "u3", "MOD-USD", Side.BUY, OrderType.LIMIT, 150, 10, StpMode.NONE));
            OrderResult mod = e.modifyOrder("MOD-USD", "bA", 150, 6); // reduce only -> keeps priority before bB
            assert mod.status() == OrderStatus.PARTIAL && mod.remainingQty() == 6;
            e.submitOrder(req("sellHit", "u3", "MOD-USD", Side.SELL, OrderType.IOC, 150, 7, StpMode.NONE));
            // bA should fill 6 first, then 1 of bB.
            OrderBookSnapshot snap = e.getOrderBook("MOD-USD", 20);
            boolean foundB150 = false;
            for (BookLevel l : snap.bids()) if (l.priceTicks() == 150) { foundB150 = true; assert l.totalQuantity() == 9 && l.orderCount() == 1; }
            assert foundB150;

            // modifyOrder: insufficient balance on price increase -> REJECTED and unchanged.
            e.deposit("u4", "USD", 1000);
            e.submitOrder(req("bSmall", "u4", "MOD-USD", Side.BUY, OrderType.LIMIT, 10, 5, StpMode.NONE)); // 50 reserved
            OrderResult badMod = e.modifyOrder("MOD-USD", "bSmall", 500, 10); // needs 5000 -> insufficient
            assert badMod.status() == OrderStatus.REJECTED;
            assert e.getBalance("u4", "USD").reserved() == 50 && e.getBalance("u4", "USD").available() == 950;
        }
    }

    static void testSlowListenerIsolation() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            for (String s : new String[]{"SLOW-USD", "FAST1-USD", "FAST2-USD", "FAST3-USD", "FAST4-USD"}) {
                e.registerSymbol(s);
            }
            for (int u = 0; u < 10; u++) {
                e.deposit("u" + u, "USD", 1_000_000_000L);
                e.deposit("u" + u, "BTC", 10_000_000L);
                e.deposit("u" + u, "SLOW", 10_000_000L);
            }
            e.setTradeListener("SLOW-USD", t -> {
                try { Thread.sleep(50); } catch (InterruptedException ignored) {}
            });
            AtomicBoolean stop = new AtomicBoolean(false);
            ExecutorService pool = Executors.newFixedThreadPool(16);
            // Start background SLOW load producing trades continuously.
            for (int t = 0; t < 6; t++) {
                final int tid = t;
                pool.submit(() -> {
                    int i = 0;
                    while (!stop.get()) {
                        int u = (tid % 4);
                        e.submitOrder(req("s-" + tid + "-" + (i++), "u" + u, "SLOW-USD", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
                        e.submitOrder(req("b-" + tid + "-" + i, "u" + (u + 4), "SLOW-USD", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                    }
                });
            }
            Thread.sleep(100); // allow slow listeners to be mid-sleep
            long start = System.nanoTime();
            ExecutorService fastPool = Executors.newFixedThreadPool(8);
            List<Future<?>> futs = new ArrayList<>();
            for (int k = 0; k < 800; k++) {
                final int i = k;
                final String sym = "FAST" + (i % 4 + 1) + "-USD";
                futs.add(fastPool.submit(() -> {
                    String id = "f-" + i;
                    // Maker at 100, taker at 100 from another user -> 800 orders complete quickly even with trades.
                    e.submitOrder(req(id + "a", "u1", sym, Side.SELL, OrderType.LIMIT, 100 + (i % 50), 1, StpMode.NONE));
                    e.submitOrder(req(id + "b", "u8", sym, Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                }));
            }
            for (Future<?> f : futs) f.get(2, TimeUnit.SECONDS);
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            stop.set(true);
            pool.shutdownNow();
            fastPool.shutdownNow();
            pool.awaitTermination(2, TimeUnit.SECONDS);
            fastPool.awaitTermination(2, TimeUnit.SECONDS);
            System.out.println("Slow-listener FAST 800x2 orders elapsed ms: " + elapsedMs);
            // 800 order submissions per spec (we submitted 1600 submissions incl. makers) must be < 300ms.
            assert elapsedMs < 300 : "Fast symbols too slow during slow listener: " + elapsedMs + "ms";
        }
    }

    static void testThroughputAndConservation() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            int nSym = 8, nUser = 32;
            String[] assets = {"USD", "A0", "A1", "A2", "A3", "A4", "A5", "A6", "A7"};
            Map<String, Long> totalDeposits = new HashMap<>();
            for (int s = 0; s < nSym; s++) e.registerSymbol("S" + s + "-USD");
            for (int u = 0; u < nUser; u++) {
                for (String a : assets) {
                    e.deposit("u" + u, a, 10_000_000L);
                    totalDeposits.merge(a, 10_000_000L, Long::sum);
                }
            }

            long start = System.nanoTime();
            ExecutorService pool = Executors.newFixedThreadPool(nSym);
            AtomicInteger idGen = new AtomicInteger();
            List<Future<?>> futs = new ArrayList<>();
            for (int t = 0; t < nSym; t++) {
                final int symIdx = t;
                futs.add(pool.submit(() -> {
                    java.util.Random rnd = new java.util.Random(1234 + symIdx);
                    String sym = "S" + symIdx + "-USD";
                    String base = "A" + symIdx;
                    List<String> ownOpen = new ArrayList<>();
                    for (int i = 0; i < 3200; i++) { // 25,600 actions across 8 threads
                        int action = rnd.nextInt(10);
                        String u = "u" + rnd.nextInt(nUser);
                        if (action < 6) {
                            long p = 90 + rnd.nextInt(20);
                            OrderResult r = e.submitOrder(req("o-" + symIdx + "-" + idGen.getAndIncrement(), u, sym,
                                    rnd.nextBoolean() ? Side.BUY : Side.SELL,
                                    action < 4 ? OrderType.LIMIT : OrderType.IOC, p, 1 + rnd.nextInt(5), StpMode.NONE));
                            if (r.status() == OrderStatus.OPEN || r.status() == OrderStatus.PARTIAL) ownOpen.add(r.orderId());
                        } else if (action < 9) {
                            e.cancelOrder(sym, "o-" + symIdx + "-" + rnd.nextInt(idGen.get() + 1));
                        } else {
                            e.submitOrder(req("m-" + symIdx + "-" + idGen.getAndIncrement(), u, sym, Side.BUY, OrderType.MARKET, 0, 2, StpMode.NONE));
                        }
                    }
                }));
            }
            for (Future<?> f : futs) f.get(30, TimeUnit.SECONDS);
            long ms = (System.nanoTime() - start) / 1_000_000;
            pool.shutdown();
            System.out.println("Throughput 25,600 mixed ops elapsed ms: " + ms);
            assert ms < 2000 : "Throughput SLA exceeded: " + ms;

            for (int u = 0; u < nUser; u++) {
                for (String a : assets) {
                    BalanceSnapshot bs = e.getBalance("u" + u, a);
                    assert bs.available() >= 0 && bs.reserved() >= 0 : "negative balance";
                }
            }
            long[] sum = new long[assets.length];
            for (int u = 0; u < nUser; u++) {
                for (int ai = 0; ai < assets.length; ai++) {
                    BalanceSnapshot bs = e.getBalance("u" + u, assets[ai]);
                    sum[ai] += bs.available() + bs.reserved();
                }
            }
            for (int ai = 0; ai < assets.length; ai++) {
                assert sum[ai] == totalDeposits.get(assets[ai]) : "asset conservation failed for " + assets[ai] + ": " + sum[ai] + " vs " + totalDeposits.get(assets[ai]);
            }
        }
    }

    static void testWalReplay() throws Exception {
        Path dir = Files.createTempDirectory("ex-wal-test");
        Path wal = dir.resolve("exchange.wal");
        String digest1, snapBids1, balances1;
        try (MatchingEngine e = new MatchingEngine(wal)) {
            e.registerSymbol("BTC-USD");
            e.registerSymbol("ETH-USD");
            e.deposit("a", "USD", 500_000);
            e.deposit("b", "BTC", 1000);
            e.deposit("b", "ETH", 1000);
            e.submitOrder(req("s1", "b", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 20, StpMode.NONE));
            e.submitOrder(req("s2", "b", "BTC-USD", Side.SELL, OrderType.LIMIT, 102, 15, StpMode.NONE));
            e.submitOrder(req("b1", "a", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 25, StpMode.NONE));
            e.submitOrder(req("m1", "a", "ETH-USD", Side.SELL, OrderType.LIMIT, 50, 10, StpMode.NONE));
            e.submitOrder(req("m2", "a", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 45, 10, StpMode.NONE));
            e.cancelOrder("BTC-USD", "s2");
            e.modifyOrder("BTC-USD", "s1", 103, 5);
            e.modifyOrder("ETH-USD", "m2", 45, 6);
            e.deposit("c", "USD", 777);

            digest1 = e.getStateDigest();
            snapBids1 = e.getOrderBook("BTC-USD", 10).toString();
            balances1 = e.getBalance("a", "USD") + ":" + e.getBalance("a", "BTC") + ":" + e.getBalance("b", "BTC");
        }
        try (MatchingEngine reopened = new MatchingEngine(wal)) {
            assert reopened.getStateDigest().equals(digest1) : "WAL digest mismatch after reopen";
            assert reopened.getOrderBook("BTC-USD", 10).toString().equals(snapBids1);
            String b2 = reopened.getBalance("a", "USD") + ":" + reopened.getBalance("a", "BTC") + ":" + reopened.getBalance("b", "BTC");
            assert b2.equals(balances1) : "WAL balances mismatch: " + b2 + " vs " + balances1;
        }
        Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(p -> { try { Files.delete(p); } catch (Exception ignored) {} });
    }

    static void testSagaRetriesAndCrashRecovery() throws Exception {
        Path dir = Files.createTempDirectory("saga-test");
        Path log = dir.resolve("saga.log");

        // 1. Retry succeeds on attempt 2 and saga completes.
        try (SagaOrchestrator s = new SagaOrchestrator(log, 2)) {
            AtomicInteger calls = new AtomicInteger();
            SagaStatus st = s.executeSaga("ok-retry", List.of(
                    step("a", id -> {}, id -> {}),
                    step("b", id -> { if (calls.incrementAndGet() < 2) throw new Exception("flaky"); }, id -> {})
            ));
            assert st == SagaStatus.COMPLETED && calls.get() == 2;
            s.executeSaga("ok-retry", List.of(step("x", id -> { throw new AssertionError("re-executed!"); }, id -> {})));
            assert s.getStatus("ok-retry") == SagaStatus.COMPLETED;
        }

        // 2. Step exhausts retries -> compensates prior steps in reverse order, skips failed step.
        List<String> trace = new ArrayList<>();
        try (SagaOrchestrator s = new SagaOrchestrator(log, 1)) {
            SagaStatus st = s.executeSaga("comp-1", List.of(
                    step("s0", id -> {}, id -> trace.add("c0")),
                    step("s1", id -> {}, id -> trace.add("c1")),
                    step("s2-fail", id -> { throw new Exception("boom"); }, id -> trace.add("c2-SHOULD-NOT-RUN"))
            ));
            assert st == SagaStatus.COMPENSATED && trace.equals(List.of("c1", "c0")) : "comp trace: " + trace;
        }

        // 3. Exact crash scenario: Steps 0,1,2 executed, Step 3 fails -> compensation starts.
        // Step 2 compensates successfully (and is persisted); Step 1 compensate throws an uncaught Error (simulated JVM crash).
        Path crashLog = dir.resolve("crash.log");
        List<String> compCalls = new ArrayList<>();
        try (SagaOrchestrator crashing = new SagaOrchestrator(crashLog, 0)) {
            List<SagaStep> steps = List.of(
                    step("S0", id -> {}, id -> compCalls.add("comp-S0")),
                    step("S1", id -> {}, id -> { throw new SimulatedCrashError(); }),
                    step("S2", id -> {}, id -> compCalls.add("comp-S2")),
                    step("S3-fail", id -> { throw new Exception("step failed"); }, id -> { throw new AssertionError("must not compensate failed step"); })
            );
            crashing.executeSaga("cs", steps);
            throw new AssertionError("expected SimulatedCrashError");
        } catch (SimulatedCrashError expected) {
            assert compCalls.equals(List.of("comp-S2")) : "pre-crash comp calls: " + compCalls;
        }

        // Reopen new orchestrator and resume: must ONLY compensate S1 then S0, never S2 again.
        try (SagaOrchestrator recovered = new SagaOrchestrator(crashLog, 0)) {
            Map<String, List<SagaStep>> registry = new HashMap<>();
            registry.put("cs", List.of(
                    step("S0", id -> {}, id -> compCalls.add("comp-S0")),
                    step("S1", id -> {}, id -> compCalls.add("comp-S1")),
                    step("S2", id -> {}, id -> compCalls.add("comp-S2-DUPLICATE!")),
                    step("S3-fail", id -> { throw new AssertionError("no re-execute"); }, id -> {})
            ));
            Map<String, SagaStatus> out = recovered.resumePendingSagas(registry);
            assert out.get("cs") == SagaStatus.COMPENSATED : "resume status: " + out;
            assert recovered.getStatus("cs") == SagaStatus.COMPENSATED;
        }
        assert compCalls.equals(List.of("comp-S2", "comp-S1", "comp-S0")) : "resumed compensation order: " + compCalls;

        // 4. Crash mid-execute: forward-recovery resumes remaining steps without repeating completed S0.
        Path execCrashLog = dir.resolve("exec-crash.log");
        AtomicInteger e0Runs = new AtomicInteger();
        AtomicInteger e1Runs = new AtomicInteger();
        try (SagaOrchestrator crashing = new SagaOrchestrator(execCrashLog, 0)) {
            crashing.executeSaga("ex", List.of(
                    step("E0", id -> e0Runs.incrementAndGet(), id -> {}),
                    step("E1", id -> { e1Runs.incrementAndGet(); throw new SimulatedCrashError(); }, id -> {})
            ));
        } catch (SimulatedCrashError expected) {}
        try (SagaOrchestrator recovered = new SagaOrchestrator(execCrashLog, 0)) {
            Map<String, List<SagaStep>> reg = new HashMap<>();
            reg.put("ex", List.of(
                    step("E0", id -> e0Runs.incrementAndGet(), id -> {}),
                    step("E1", id -> e1Runs.incrementAndGet(), id -> {})
            ));
            Map<String, SagaStatus> out = recovered.resumePendingSagas(reg);
            assert out.get("ex") == SagaStatus.COMPLETED;
        }
        assert e0Runs.get() == 1 && e1Runs.get() == 2 : "exec resume counts e0=" + e0Runs + " e1=" + e1Runs;

        Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(p -> { try { Files.delete(p); } catch (Exception ignored) {} });
    }

    private static class SimulatedCrashError extends Error {}

    private interface Exec { void run(String id) throws Exception; }
    private static SagaStep step(String name, Exec ex, Exec comp) {
        return new SagaStep() {
            public String name() { return name; }
            public void execute(String sagaId) throws Exception { ex.run(sagaId); }
            public void compensate(String sagaId) throws Exception { comp.run(sagaId); }
        };
    }
}
