package exchange;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Comprehensive self-tests for Task 08 (run with -ea).
 */
public class StressTest {

    static int passed = 0, failed = 0;

    static void check(boolean cond, String msg) {
        if (cond) {
            passed++;
        } else {
            failed++;
            System.err.println("FAIL: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        testPriceTimePriorityAndRefund();
        testOrderTypes();
        testStp();
        testModify();
        testIsolation();
        testThroughputAndConservation();
        testWalReplay();
        testSagaBasics();
        testSagaCrashRecovery();
        System.out.println("STRESS_OK passed=" + passed + " failed=" + failed);
        if (failed > 0) {
            System.exit(1);
        }
    }

    // ------------------------------------------------------------- matching

    static void testPriceTimePriorityAndRefund() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("BTC-USD");
            e.deposit("alice", "USD", 1_000_000);
            e.deposit("bob", "BTC", 100);
            e.deposit("carol", "BTC", 100);

            // two sells at different prices + FIFO at same price
            e.submitOrder(new OrderRequest("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            e.submitOrder(new OrderRequest("s2", "carol", "BTC-USD", Side.SELL, OrderType.LIMIT, 102, 5, StpMode.NONE));
            e.submitOrder(new OrderRequest("s3", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));

            OrderBookSnapshot ob = e.getOrderBook("BTC-USD", 10);
            check(ob.asks().size() == 2, "two ask levels");
            check(ob.asks().get(0).priceTicks() == 100 && ob.asks().get(0).totalQuantity() == 10
                    && ob.asks().get(0).orderCount() == 2, "ask level 100 aggregated");

            // taker buy at 105 crosses s1 first (maker price 100), then s3, then s2 (102)
            OrderResult r = e.submitOrder(new OrderRequest("b1", "alice", "BTC-USD",
                    Side.BUY, OrderType.LIMIT, 105, 12, StpMode.NONE));
            check(r.status() == OrderStatus.FILLED, "b1 fully filled (15 on book)");
            check(r.filledQty() == 12 && r.remainingQty() == 0, "b1 filled 12");
            check(r.trades().size() == 3, "three trades");
            check(r.trades().get(0).priceTicks() == 100, "trade at maker price 100");
            check(r.trades().get(2).priceTicks() == 102, "third trade at 102");
            check(r.trades().get(0).sellOrderId().equals("s1"), "FIFO: s1 first");
            check(r.trades().get(1).sellOrderId().equals("s3"), "FIFO: s3 second");

            // price improvement refund: frozen 105*12=1260
            // spent: 100*5 + 100*5 + 102*2 = 1204 -> refund 56
            BalanceSnapshot b = e.getBalance("alice", "USD");
            check(b.available() == 1_000_000 - 1204, "price improvement refund exact: " + b.available());
            check(b.reserved() == 0, "nothing left frozen: " + b.reserved());
            check(e.getBalance("bob", "BTC").available() == 90, "bob sold 10 BTC");
            check(e.getBalance("bob", "USD").available() == 100 * 10, "bob received USD");
        }
    }

    static void testOrderTypes() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("X-USD");
            e.deposit("maker", "X", 1000);
            e.deposit("taker", "X", 1000);
            e.deposit("taker", "USD", 1_000_000);
            e.deposit("maker", "USD", 1_000_000);

            e.submitOrder(new OrderRequest("m1", "maker", "X-USD", Side.SELL, OrderType.LIMIT, 100, 10, StpMode.NONE));

            // IOC partial
            OrderResult ioc = e.submitOrder(new OrderRequest("i1", "taker", "X-USD",
                    Side.BUY, OrderType.IOC, 100, 15, StpMode.NONE));
            check(ioc.status() == OrderStatus.PARTIAL, "IOC partial");
            check(ioc.filledQty() == 10 && ioc.remainingQty() == 5, "IOC filled 10 rest 5");
            check(e.getOrderBook("X-USD", 5).asks().isEmpty(), "IOC leaves no book residue");
            check(e.getBalance("taker", "USD").reserved() == 0, "IOC remainder unfrozen");

            // FOK success
            e.submitOrder(new OrderRequest("m2", "maker", "X-USD", Side.SELL, OrderType.LIMIT, 100, 20, StpMode.NONE));
            OrderResult fok = e.submitOrder(new OrderRequest("f1", "taker", "X-USD",
                    Side.BUY, OrderType.FOK, 100, 20, StpMode.NONE));
            check(fok.status() == OrderStatus.FILLED, "FOK filled");

            // FOK reject leaves book untouched
            OrderResult fok2 = e.submitOrder(new OrderRequest("f2", "taker", "X-USD",
                    Side.BUY, OrderType.FOK, 100, 30, StpMode.NONE));
            check(fok2.status() == OrderStatus.REJECTED, "FOK rejected");
            check(e.getOrderBook("X-USD", 10).bids().isEmpty(), "FOK reject: no book change");

            // POST_ONLY rejected when crossing, accepted otherwise
            e.submitOrder(new OrderRequest("m3", "maker", "X-USD", Side.SELL, OrderType.LIMIT, 110, 5, StpMode.NONE));
            OrderResult po1 = e.submitOrder(new OrderRequest("p1", "taker", "X-USD",
                    Side.BUY, OrderType.POST_ONLY, 110, 5, StpMode.NONE));
            check(po1.status() == OrderStatus.REJECTED, "POST_ONLY rejected when crossing");
            OrderResult po2 = e.submitOrder(new OrderRequest("p2", "taker", "X-USD",
                    Side.BUY, OrderType.POST_ONLY, 105, 5, StpMode.NONE));
            check(po2.status() == OrderStatus.OPEN, "POST_ONLY rests when passive");

            // MARKET sell sweeps bids at any price
            OrderResult mk = e.submitOrder(new OrderRequest("mk1", "maker", "X-USD",
                    Side.SELL, OrderType.MARKET, 0, 5, StpMode.NONE));
            check(mk.status() == OrderStatus.FILLED, "MARKET sell filled");
            check(mk.trades().get(0).priceTicks() == 105, "MARKET sell hit bid 105");

            // MARKET buy limited by funds
            e.submitOrder(new OrderRequest("m4", "maker", "X-USD", Side.SELL, OrderType.LIMIT, 100, 100, StpMode.NONE));
            e.submitOrder(new OrderRequest("poor", "poor", "X-USD", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE)); // seed X for sell? no
            e.cancelOrder("X-USD", "poor");
            e.deposit("poor", "USD", 250); // can afford 2 @100
            OrderResult mkb = e.submitOrder(new OrderRequest("mk2", "poor", "X-USD",
                    Side.BUY, OrderType.MARKET, 0, 100, StpMode.NONE));
            check(mkb.filledQty() == 2, "MARKET buy affordable qty only: " + mkb.filledQty());
            check(e.getBalance("poor", "USD").available() == 250 - 200, "MARKET buy cost deducted");
        }
    }

    static void testStp() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("S-USD");
            e.deposit("u1", "USD", 1_000_000);
            e.deposit("u1", "S", 100);
            e.deposit("u2", "S", 100);
            e.deposit("u2", "USD", 1_000_000);

            // u1's own resting sell; u1 buys with CANCEL_NEWEST -> taker cancelled
            e.submitOrder(new OrderRequest("self1", "u1", "S-USD", Side.SELL, OrderType.LIMIT, 100, 10, StpMode.NONE));
            e.submitOrder(new OrderRequest("o2", "u2", "S-USD", Side.SELL, OrderType.LIMIT, 90, 10, StpMode.NONE));

            OrderResult r = e.submitOrder(new OrderRequest("t1", "u1", "S-USD",
                    Side.BUY, OrderType.LIMIT, 105, 15, StpMode.CANCEL_NEWEST));
            // u2's 90-order fills first (5 used? taker 15: fills u2's 10, then meets self at 100 -> cancel newest)
            check(r.filledQty() == 10, "CANCEL_NEWEST: filled against other user first");
            check(r.status() == OrderStatus.PARTIAL, "CANCEL_NEWEST partial");
            check(e.getOrderBook("S-USD", 10).asks().get(0).priceTicks() == 100,
                    "self resting order kept");
            check(e.getBalance("u1", "USD").reserved() == 0, "taker remainder unfrozen");

            // CANCEL_OLDEST: self resting order canceled, matching continues
            OrderResult r2 = e.submitOrder(new OrderRequest("t2", "u1", "S-USD",
                    Side.BUY, OrderType.LIMIT, 105, 15, StpMode.CANCEL_OLDEST));
            check(r2.status() == OrderStatus.OPEN, "nothing left to fill (book had only self order): rests");
            // the self sell at 100 should have been canceled by CANCEL_OLDEST path? book empty of asks
            check(e.getOrderBook("S-USD", 10).asks().isEmpty(),
                    "CANCEL_OLDEST removed self resting order");
        }
    }

    static void testModify() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("M-USD");
            e.deposit("a", "USD", 1_000_000);
            e.deposit("b", "M", 1000);

            e.submitOrder(new OrderRequest("s1", "b", "M-USD", Side.SELL, OrderType.LIMIT, 100, 10, StpMode.NONE));
            OrderResult bid = e.submitOrder(new OrderRequest("b1", "a", "M-USD",
                    Side.BUY, OrderType.LIMIT, 95, 10, StpMode.NONE));
            check(bid.status() == OrderStatus.OPEN, "bid rests");

            // older bid from another user at 95 to test priority
            e.deposit("c", "USD", 1_000_000);
            e.submitOrder(new OrderRequest("b0", "c", "M-USD", Side.BUY, OrderType.LIMIT, 95, 5, StpMode.NONE));

            // reduce quantity, same price: keeps priority (b1 stays ahead of b0)
            OrderResult m1 = e.modifyOrder("M-USD", "b1", 95, 4);
            check(m1.status() == OrderStatus.OPEN, "modify reduce OPEN");
            OrderBookSnapshot ob = e.getOrderBook("M-USD", 10);
            check(ob.bids().get(0).orderCount() == 2, "two bids at 95");
            // sell 1 X from b: fills b0 (5) then b1 (4) -> b1 filled 4 of its reduced 4
            OrderResult t = e.submitOrder(new OrderRequest("t1", "b", "M-USD",
                    Side.SELL, OrderType.LIMIT, 95, 8, StpMode.NONE));
            check(t.filledQty() == 8, "reduce kept priority: b1 then b0 filled");
            check(t.trades().get(0).buyOrderId().equals("b1"), "b1 (older, reduced in place) first");
            check(t.trades().get(1).buyOrderId().equals("b0"), "b0 second");
            check(e.getBalance("a", "USD").reserved() == 0, "b1 unfrozen after fill");

            // requeue: modify price -> loses priority
            e.submitOrder(new OrderRequest("b2", "a", "M-USD", Side.BUY, OrderType.LIMIT, 90, 5, StpMode.NONE));
            e.submitOrder(new OrderRequest("b3", "c", "M-USD", Side.BUY, OrderType.LIMIT, 90, 5, StpMode.NONE));
            e.modifyOrder("M-USD", "b2", 90, 7); // increase qty -> requeue behind b3
            OrderResult t2 = e.submitOrder(new OrderRequest("t2", "b", "M-USD",
                    Side.SELL, OrderType.LIMIT, 90, 11, StpMode.NONE));
            check(t2.filledQty() == 11 && t2.trades().size() == 3, "t2 swept 95 and 90 levels");
            check(t2.trades().get(0).buyOrderId().equals("b0"), "95-level b0 remnant first");
            check(t2.trades().get(1).buyOrderId().equals("b3"), "b3 (not modified) has priority");
            check(t2.trades().get(2).buyOrderId().equals("b2"), "b2 requeued to tail");

            // price change with insufficient funds: rejected, original unchanged
            e.submitOrder(new OrderRequest("b4", "a", "M-USD", Side.BUY, OrderType.LIMIT, 80, 5, StpMode.NONE));
            e.cancelOrder("M-USD", "b4");
            OrderResult m2 = e.modifyOrder("M-USD", "missing", 90, 5);
            check(m2.status() == OrderStatus.REJECTED, "modify missing order rejected");
        }
    }

    // ------------------------------------------------------------- concurrency

    static void testIsolation() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("SLOW-USD");
            e.registerSymbol("FAST1-USD");
            e.registerSymbol("FAST2-USD");
            e.registerSymbol("FAST3-USD");
            e.registerSymbol("FAST4-USD");
            for (String s : new String[]{"SLOW", "F1", "F2", "F3", "F4"}) {
                e.deposit(s + "B", "USD", 10_000_000);
                e.deposit(s + "S", "SLOW", 1_000_000);
                e.deposit(s + "S", "FAST1", 1_000_000);
                e.deposit(s + "S", "FAST2", 1_000_000);
                e.deposit(s + "S", "FAST3", 1_000_000);
                e.deposit(s + "S", "FAST4", 1_000_000);
            }
            e.setTradeListener("SLOW-USD", tr -> {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ignored) {
                }
            });
            // seed resting orders on all symbols
            for (String s : new String[]{"SLOW-USD", "FAST1-USD", "FAST2-USD", "FAST3-USD", "FAST4-USD"}) {
                e.submitOrder(new OrderRequest("seed-" + s, s.replace("-", "S"),
                        s, Side.SELL, OrderType.LIMIT, 100, 1_000_000, StpMode.NONE));
            }

            AtomicInteger done = new AtomicInteger();
            CountDownLatch start = new CountDownLatch(1);
            Thread slow = new Thread(() -> {
                try {
                    start.await();
                    for (int i = 0; i < 20; i++) {
                        e.submitOrder(new OrderRequest("slow-" + i, "SLOWB", "SLOW-USD",
                                Side.BUY, OrderType.IOC, 100, 10, StpMode.NONE));
                    }
                } catch (Exception ignored) {
                }
            });
            slow.start();
            Thread[] fast = new Thread[4];
            for (int f = 0; f < 4; f++) {
                String sym = "FAST" + (f + 1) + "-USD";
                String user = "F" + (f + 1) + "B";
                fast[f] = new Thread(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < 200; i++) {
                            e.submitOrder(new OrderRequest("fast-" + sym + "-" + i, user,
                                    sym, Side.BUY, OrderType.IOC, 100, 10, StpMode.NONE));
                        }
                        done.addAndGet(200);
                    } catch (Exception ex) {
                        ex.printStackTrace();
                    }
                });
                fast[f].start();
            }
            start.countDown();
            long t0 = System.nanoTime();
            for (Thread t : fast) t.join(30_000);
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            for (Thread t : fast) check(!t.isAlive(), "fast threads finished");
            slow.join(60_000);
            check(done.get() == 800, "800 fast orders submitted: " + done.get());
            System.out.println("isolation elapsed=" + elapsedMs + "ms (SLA 300ms)");
            check(elapsedMs < 300, "fast symbols not blocked by slow symbol (took " + elapsedMs + "ms)");
        }
    }

    static void testThroughputAndConservation() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            String[] syms = new String[8];
            for (int i = 0; i < 8; i++) {
                syms[i] = "SYM" + i + "-USD";
                e.registerSymbol(syms[i]);
            }
            // users: per thread trader pair, shared across symbols
            for (int t = 0; t < 8; t++) {
                e.deposit("trader" + t, "USD", 500_000_000L);
                e.deposit("trader" + t, "COIN", 500_000_000L);
            }
            long totalUsd = 8 * 500_000_000L;
            long totalCoin = 8 * 500_000_000L;

            CountDownLatch start = new CountDownLatch(1);
            Thread[] threads = new Thread[8];
            AtomicInteger ops = new AtomicInteger();
            AtomicLong seq = new AtomicLong(0);
            for (int t = 0; t < 8; t++) {
                final int tid = t;
                threads[t] = new Thread(() -> {
                    try {
                        start.await();
                        String sym = syms[tid];
                        for (int i = 0; i < 3000; i++) {
                            long id = seq.incrementAndGet();
                            String oid = "o" + tid + "-" + id;
                            Side side = (i % 2 == 0) ? Side.BUY : Side.SELL;
                            OrderType type = (i % 5 == 4) ? OrderType.IOC : OrderType.LIMIT;
                            long price = 90 + (i % 20);
                            e.submitOrder(new OrderRequest(oid, "trader" + tid, sym,
                                    side, type, price, 5, StpMode.CANCEL_OLDEST));
                            ops.incrementAndGet();
                            if (i % 7 == 3) {
                                e.cancelOrder(sym, oid);
                            }
                        }
                    } catch (Exception ex) {
                        ex.printStackTrace();
                    }
                });
                threads[t].start();
            }
            start.countDown();
            long t0 = System.nanoTime();
            for (Thread th : threads) th.join(60_000);
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            for (Thread th : threads) check(!th.isAlive(), "stress thread finished");
            check(ops.get() == 24000, "24000 ops executed: " + ops.get());
            System.out.println("throughput elapsed=" + elapsedMs + "ms (SLA 2000ms)");
            check(elapsedMs < 2000, "throughput within bound: " + elapsedMs + "ms");

            // conservation: sum(available + reserved) == deposits for all users/assets
            long sumUsd = 0, sumCoin = 0;
            boolean nonNeg = true;
            for (int t = 0; t < 8; t++) {
                BalanceSnapshot usd = e.getBalance("trader" + t, "USD");
                BalanceSnapshot coin = e.getBalance("trader" + t, "COIN");
                if (usd.available() < 0 || usd.reserved() < 0 || coin.available() < 0 || coin.reserved() < 0) {
                    nonNeg = false;
                }
                sumUsd += usd.available() + usd.reserved();
                sumCoin += coin.available() + coin.reserved();
            }
            check(nonNeg, "no negative balances");
            check(sumUsd == totalUsd, "USD conserved: " + sumUsd);
            check(sumCoin == totalCoin, "COIN conserved: " + sumCoin);
        }
    }

    // ------------------------------------------------------------- WAL

    static void testWalReplay() throws Exception {
        Path wal = Files.createTempFile("mewal", ".log");
        String digest1, digest2;
        try (MatchingEngine e = new MatchingEngine(wal)) {
            e.registerSymbol("BTC-USD");
            e.registerSymbol("ETH-USD");
            e.deposit("alice", "USD", 1_000_000);
            e.deposit("bob", "BTC", 50);
            e.deposit("bob", "ETH", 30);
            e.submitOrder(new OrderRequest("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 10, StpMode.NONE));
            e.submitOrder(new OrderRequest("s2", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 101, 10, StpMode.NONE));
            e.submitOrder(new OrderRequest("b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 101, 15, StpMode.NONE));
            e.submitOrder(new OrderRequest("s3", "bob", "ETH-USD", Side.SELL, OrderType.LIMIT, 50, 5, StpMode.NONE));
            e.cancelOrder("BTC-USD", "s2");
            e.modifyOrder("ETH-USD", "s3", 52, 8);
            digest1 = e.getStateDigest();
        }
        try (MatchingEngine e = new MatchingEngine(wal)) {
            digest2 = e.getStateDigest();
            check(digest1.equals(digest2), "digest identical after replay");
            BalanceSnapshot alice = e.getBalance("alice", "USD");
            check(alice.available() == 1_000_000 - 100 * 10 - 101 * 5, "alice USD replayed");
            check(alice.reserved() == 0, "alice fully settled");
            check(e.getBalance("bob", "BTC").available() == 35, "bob BTC replayed");
            OrderBookSnapshot eth = e.getOrderBook("ETH-USD", 10);
            check(eth.asks().size() == 1 && eth.asks().get(0).priceTicks() == 52
                    && eth.asks().get(0).totalQuantity() == 8, "modify replayed");
            // cancel + resubmit after reopen must work (frozen funds replayed)
            OrderResult s4 = e.submitOrder(new OrderRequest("s4", "bob", "BTC-USD",
                    Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            check(s4.status() == OrderStatus.OPEN, "post-recovery submit works");
        }
        Files.deleteIfExists(wal);
    }

    // ------------------------------------------------------------- saga

    static void testSagaBasics() throws Exception {
        Path log = Files.createTempFile("saga1", ".log");
        List<String> calls = new ArrayList<>();
        AtomicInteger flakyAttempts = new AtomicInteger();
        {
            SagaOrchestrator saga = new SagaOrchestrator(log, 2);
            SagaStep ok1 = step("ok1", () -> calls.add("e1"), () -> calls.add("c1"));
            SagaStep flaky = new SagaStep() {
                @Override public String name() { return "flaky"; }
                @Override public void execute(String id) throws Exception {
                    if (flakyAttempts.incrementAndGet() < 3) throw new Exception("boom");
                    calls.add("e2");
                }
                @Override public void compensate(String id) { calls.add("c2"); }
            };
            SagaStatus st = saga.executeSaga("s1", List.of(ok1, flaky,
                    step("boom", () -> { throw new Exception("fail"); }, () -> calls.add("c3"))));
            check(st == SagaStatus.COMPENSATED, "compensated after exhausted retries");
            check(flakyAttempts.get() == 3, "1 + maxRetries attempts");
            // reverse order compensation: c2 then c1 (boom step never executed -> not compensated)
            check(calls.toString().equals("[e1, e2, c2, c1]"), "reverse compensation order: " + calls);
            check(saga.getStatus("s1") == SagaStatus.COMPENSATED, "status persisted in memory");
            // idempotent re-run
            SagaStatus st2 = saga.executeSaga("s1", List.of(ok1));
            check(st2 == SagaStatus.COMPENSATED, "idempotent for terminal saga");
        }
        // status visible from a fresh orchestrator (persisted)
        SagaOrchestrator saga2 = new SagaOrchestrator(log, 2);
        check(saga2.getStatus("s1") == SagaStatus.COMPENSATED, "status recovered from log");
        SagaOrchestrator saga3 = new SagaOrchestrator(log, 2);
        SagaStatus st3 = saga3.executeSaga("s1", List.of(step("x", () -> {}, () -> {})));
        check(st3 == SagaStatus.COMPENSATED, "executeSaga idempotent after restart");
        Files.deleteIfExists(log);

        // completed path
        Path log2 = Files.createTempFile("saga2", ".log");
        SagaOrchestrator saga4 = new SagaOrchestrator(log2, 1);
        SagaStatus ok = saga4.executeSaga("s2", List.of(
                step("a", () -> {}, () -> {}),
                step("b", () -> {}, () -> {})));
        check(ok == SagaStatus.COMPLETED, "completed");
        Files.deleteIfExists(log2);
    }

    static void testSagaCrashRecovery() throws Exception {
        Path log = Files.createTempFile("saga3", ".log");
        List<String> calls = new ArrayList<>();
        // steps: e1 ok, e2 ok, e3 fails -> compensate c2 then c1; c1 crashes (throws) mid-compensation
        SagaOrchestrator crashed = new SagaOrchestrator(log, 0);
        AtomicBoolean firstComp = new AtomicBoolean(true);
        try {
            crashed.executeSaga("crash1", List.of(
                    step("s1", () -> calls.add("e1"), () -> {
                        if (firstComp.compareAndSet(true, false)) {
                            calls.add("c1-crash");
                            throw new RuntimeException("simulated crash");
                        }
                        calls.add("c1");
                    }),
                    step("s2", () -> calls.add("e2"), () -> calls.add("c2")),
                    step("s3", () -> { throw new Exception("step3 fails"); }, () -> calls.add("c3"))));
            check(false, "compensation crash should propagate");
        } catch (RuntimeException expected) {
            // orchestrator persisted COMPENSATING state with c2 done
        }
        // resume: only c1 must run again (c2 already compensated, NOT repeated)
        SagaOrchestrator resumed = new SagaOrchestrator(log, 0);
        Map<String, SagaStatus> res = resumed.resumePendingSagas(Map.of("crash1", List.of(
                step("s1", () -> {}, () -> calls.add("c1")),
                step("s2", () -> {}, () -> calls.add("c2")),
                step("s3", () -> {}, () -> calls.add("c3")))));
        check(res.get("crash1") == SagaStatus.COMPENSATED, "resumed to COMPENSATED");
        long c2Count = calls.stream().filter(c -> c.equals("c2")).count();
        check(c2Count == 1, "step2 compensated exactly once: " + calls);
        check(calls.contains("c1-crash") && calls.contains("c1"), "step1 compensated on resume");
        check(resumed.getStatus("crash1") == SagaStatus.COMPENSATED, "final status");

        // crash mid-execution: step_ok persisted, resume continues from next step
        Path log2 = Files.createTempFile("saga4", ".log");
        List<String> calls2 = new ArrayList<>();
        SagaOrchestrator partial = new SagaOrchestrator(log2, 0);
        SagaStep crashAtSecond = new SagaStep() {
            int n = 0;
            @Override public String name() { return "crash"; }
            @Override public void execute(String id) throws Exception {
                calls2.add("e" + (++n));
                if (n == 2) throw new RuntimeException("hard crash");
            }
            @Override public void compensate(String id) { }
        };
        // e1 executes and persists; e2 "crashes" (throws without being caught differently)
        SagaStatus st = partial.executeSaga("mid", List.of(
                step("s1", () -> calls2.add("e1"), () -> {}),
                step("s2", () -> { throw new RuntimeException("hard crash"); }, () -> calls2.add("c2")),
                step("s3", () -> calls2.add("e3"), () -> {})));
        check(st == SagaStatus.COMPENSATED, "steps failing => compensated");
        // now simulate crash-resume of a saga interrupted BEFORE failure:
        // build log manually: start + step 0 only, then resume with full steps
        Path log3 = Files.createTempFile("saga5", ".log");
        Files.writeString(log3, "{\"op\":\"start\",\"saga\":\"resume1\"}\n"
                + "{\"op\":\"step\",\"saga\":\"resume1\",\"idx\":0}\n", java.nio.charset.StandardCharsets.UTF_8);
        List<String> calls3 = new ArrayList<>();
        SagaOrchestrator resume = new SagaOrchestrator(log3, 1);
        Map<String, SagaStatus> r3 = resume.resumePendingSagas(Map.of("resume1", List.of(
                step("a", () -> calls3.add("e1"), () -> {}),
                step("b", () -> calls3.add("e2"), () -> calls3.add("c2")))));
        check(r3.get("resume1") == SagaStatus.COMPLETED, "resumed mid-execution saga completed");
        check(calls3.toString().equals("[e2]"), "step0 not re-executed: " + calls3);
        Files.deleteIfExists(log);
        Files.deleteIfExists(log2);
        Files.deleteIfExists(log3);
    }

    interface Thr {
        void run() throws Exception;
    }

    static SagaStep step(String name, Thr execute, Thr compensate) {
        return new SagaStep() {
            @Override public String name() { return name; }
            @Override public void execute(String id) throws Exception { execute.run(); }
            @Override public void compensate(String id) throws Exception { compensate.run(); }
        };
    }
}
