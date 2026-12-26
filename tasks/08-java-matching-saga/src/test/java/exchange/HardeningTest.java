package exchange;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class HardeningTest {
    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }

    private static OrderRequest req(String id, String user, String sym, Side side, OrderType type,
                                    long price, long qty, StpMode stp) {
        return new OrderRequest(id, user, sym, side, type, price, qty, stp);
    }

    public static void main(String[] args) throws Exception {
        testPriceImprovementAndTypes();
        testStpAndModify();
        testConcurrencyIsolation();
        testThroughputAndConservation();
        testWalReplay();
        testSaga();
        System.out.println("HARDENING_OK: Task 08 extended tests passed");
    }

    private static void testPriceImprovementAndTypes() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("BTC-USD");
            e.deposit("alice", "USD", 1000);
            e.deposit("bob", "BTC", 5);
            OrderResult sell = e.submitOrder(req("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            check(sell.status() == OrderStatus.OPEN, "sell should rest");
            OrderResult buy = e.submitOrder(req("b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 3, StpMode.NONE));
            check(buy.status() == OrderStatus.FILLED && buy.filledQty() == 3, "buy filled 3");
            check(buy.trades().size() == 1 && buy.trades().get(0).priceTicks() == 100, "maker price used");
            BalanceSnapshot usd = e.getBalance("alice", "USD");
            BalanceSnapshot btc = e.getBalance("alice", "BTC");
            check(usd.available() == 700 && usd.reserved() == 0, "price improvement refund: " + usd);
            check(btc.available() == 3 && btc.reserved() == 0, "buyer got base");
            BalanceSnapshot busd = e.getBalance("bob", "USD");
            BalanceSnapshot bbtc = e.getBalance("bob", "BTC");
            check(busd.available() == 300 && busd.reserved() == 0, "seller quote settled");
            check(bbtc.available() == 0 && bbtc.reserved() == 2, "seller base remaining reserved");

            // IOC partial with release
            e.registerSymbol("ETH-USD");
            e.deposit("s", "ETH", 10);
            e.deposit("b", "USD", 1000);
            e.submitOrder(req("as", "s", "ETH-USD", Side.SELL, OrderType.LIMIT, 50, 2, StpMode.NONE));
            OrderResult ioc = e.submitOrder(req("ib", "b", "ETH-USD", Side.BUY, OrderType.IOC, 60, 5, StpMode.NONE));
            check(ioc.status() == OrderStatus.PARTIAL && ioc.filledQty() == 2 && ioc.remainingQty() == 3, "IOC partial");
            BalanceSnapshot bUsd = e.getBalance("b", "USD");
            check(bUsd.available() == 900 && bUsd.reserved() == 0, "IOC releases remainder: " + bUsd);
            OrderBookSnapshot ethBook = e.getOrderBook("ETH-USD", 5);
            check(ethBook.asks().isEmpty() && ethBook.bids().isEmpty(), "IOC never rests");

            // FOK atomic rejection must not touch maker
            e.submitOrder(req("as2", "s", "ETH-USD", Side.SELL, OrderType.LIMIT, 50, 2, StpMode.NONE));
            OrderResult fok = e.submitOrder(req("fb", "b", "ETH-USD", Side.BUY, OrderType.FOK, 60, 5, StpMode.NONE));
            check(fok.status() == OrderStatus.REJECTED && fok.trades().isEmpty(), "FOK rejected");
            ethBook = e.getOrderBook("ETH-USD", 5);
            check(ethBook.asks().size() == 1 && ethBook.asks().get(0).totalQuantity() == 2, "FOK untouched maker");
            check(e.getBalance("b", "USD").available() == 900, "FOK untouched buyer");
            OrderResult fok2 = e.submitOrder(req("fb2", "b", "ETH-USD", Side.BUY, OrderType.FOK, 50, 2, StpMode.NONE));
            check(fok2.status() == OrderStatus.FILLED && fok2.filledQty() == 2, "FOK filled");

            // POST_ONLY
            e.submitOrder(req("ask-post", "s", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
            OrderResult postCross = e.submitOrder(req("p1", "b", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 100, 1, StpMode.NONE));
            check(postCross.status() == OrderStatus.REJECTED, "post only rejects crossing");
            OrderResult postOk = e.submitOrder(req("p2", "b", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 40, 1, StpMode.NONE));
            check(postOk.status() == OrderStatus.OPEN, "post only rests");
            ethBook = e.getOrderBook("ETH-USD", 5);
            check(ethBook.bids().size() == 1 && ethBook.bids().get(0).priceTicks() == 40, "post only in book");

            // MARKET buy and sell
            e.registerSymbol("MKT-USD");
            e.deposit("ms", "MKT", 10);
            e.deposit("mb", "USD", 1000);
            e.submitOrder(req("ms1", "ms", "MKT-USD", Side.SELL, OrderType.LIMIT, 10, 3, StpMode.NONE));
            e.submitOrder(req("ms2", "ms", "MKT-USD", Side.SELL, OrderType.LIMIT, 20, 3, StpMode.NONE));
            OrderResult mb = e.submitOrder(req("mb1", "mb", "MKT-USD", Side.BUY, OrderType.MARKET, 0, 5, StpMode.NONE));
            check(mb.status() == OrderStatus.FILLED && mb.filledQty() == 5, "market buy filled");
            check(e.getBalance("mb", "USD").available() == 1000 - 30 - 40, "market buy exact cost");
            check(e.getBalance("mb", "USD").reserved() == 0, "market buy reserved zero");
            check(e.getBalance("mb", "MKT").available() == 5, "market buy base");

            OrderResult msell = e.submitOrder(req("mb2", "mb", "MKT-USD", Side.SELL, OrderType.MARKET, 0, 5, StpMode.NONE));
            check(msell.status() == OrderStatus.CANCELED, "market sell no bid canceled");
            check(e.getBalance("mb", "MKT").available() == 5, "market sell no freeze left");

            // Insufficient balance rejected atomically
            e.deposit("poor", "USD", 10);
            OrderResult poor = e.submitOrder(req("poor1", "poor", "MKT-USD", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
            check(poor.status() == OrderStatus.REJECTED, "insufficient rejected");
            check(e.getBalance("poor", "USD").available() == 10 && e.getBalance("poor", "USD").reserved() == 0, "poor unchanged");
        }
    }

    private static void testStpAndModify() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("STP-USD");
            e.deposit("u1", "USD", 100000);
            e.deposit("u1", "STP", 100);
            e.deposit("u2", "STP", 100);
            e.deposit("u2", "USD", 100000);

            // CANCEL_NEWEST: other maker fills first, then self maker stops remaining
            e.submitOrder(req("o1", "u2", "STP-USD", Side.SELL, OrderType.LIMIT, 100, 2, StpMode.NONE));
            e.submitOrder(req("self1", "u1", "STP-USD", Side.SELL, OrderType.LIMIT, 101, 3, StpMode.NONE));
            OrderResult cn = e.submitOrder(req("t1", "u1", "STP-USD", Side.BUY, OrderType.LIMIT, 102, 3, StpMode.CANCEL_NEWEST));
            check(cn.status() == OrderStatus.PARTIAL && cn.filledQty() == 2 && cn.remainingQty() == 1, "CANCEL_NEWEST partial");
            OrderBookSnapshot book = e.getOrderBook("STP-USD", 5);
            check(book.asks().size() == 1 && book.asks().get(0).priceTicks() == 101 && book.asks().get(0).totalQuantity() == 3,
                    "self maker kept");
            // No resting taker order for STP-CANCEL_NEWEST
            check(book.bids().isEmpty(), "cancel newest does not rest remaining");
            check(e.getBalance("u1", "USD").reserved() == 0, "cancel newest released funds");

            // CANCEL_OLDEST: cancels self maker, continues to other maker
            e.registerSymbol("STP2-USD");
            e.deposit("v1", "STP2", 100);
            e.deposit("v1", "USD", 100000);
            e.deposit("v2", "STP2", 100);
            e.submitOrder(req("vs", "v1", "STP2-USD", Side.SELL, OrderType.LIMIT, 100, 2, StpMode.NONE));
            e.submitOrder(req("vo", "v2", "STP2-USD", Side.SELL, OrderType.LIMIT, 101, 5, StpMode.NONE));
            long v1BaseBefore = e.getBalance("v1", "STP2").available() + e.getBalance("v1", "STP2").reserved();
            check(v1BaseBefore == 100, "v1 base total");
            OrderResult co = e.submitOrder(req("vt", "v1", "STP2-USD", Side.BUY, OrderType.LIMIT, 102, 4, StpMode.CANCEL_OLDEST));
            check(co.status() == OrderStatus.FILLED && co.filledQty() == 4, "CANCEL_OLDEST filled");
            OrderBookSnapshot b2 = e.getOrderBook("STP2-USD", 5);
            check(b2.asks().size() == 1 && b2.asks().get(0).priceTicks() == 101 && b2.asks().get(0).totalQuantity() == 1,
                    "self maker removed and other reduced");
            BalanceSnapshot v1Base = e.getBalance("v1", "STP2");
            check(v1Base.available() == 104 && v1Base.reserved() == 0, "cancel oldest maker unfrozen: " + v1Base);

            // Modify decrease keeps time priority
            e.registerSymbol("MOD-USD");
            e.deposit("ma", "MOD", 10);
            e.deposit("mb", "MOD", 10);
            e.deposit("mc", "USD", 10000);
            e.submitOrder(req("m1", "ma", "MOD-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            e.submitOrder(req("m2", "mb", "MOD-USD", Side.SELL, OrderType.LIMIT, 100, 3, StpMode.NONE));
            OrderResult mod = e.modifyOrder("MOD-USD", "m1", 100, 2);
            check(mod.status() != OrderStatus.REJECTED && mod.remainingQty() == 2, "modify decrease");
            BalanceSnapshot ma = e.getBalance("ma", "MOD");
            check(ma.reserved() == 2 && ma.available() == 8, "decrease releases excess: " + ma);
            OrderResult cross = e.submitOrder(req("m3", "mc", "MOD-USD", Side.BUY, OrderType.LIMIT, 100, 3, StpMode.NONE));
            check(cross.trades().size() == 2, "two maker fills");
            check(cross.trades().get(0).sellOrderId().equals("m1") && cross.trades().get(0).quantity() == 2,
                    "m1 kept priority: " + cross.trades());
            check(cross.trades().get(1).sellOrderId().equals("m2") && cross.trades().get(1).quantity() == 1,
                    "then m2");

            // Modify increase re-queues at tail
            e.registerSymbol("MOD2-USD");
            e.deposit("na", "MOD2", 10);
            e.deposit("nb", "MOD2", 10);
            e.deposit("nc", "USD", 10000);
            e.submitOrder(req("n1", "na", "MOD2-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            e.submitOrder(req("n2", "nb", "MOD2-USD", Side.SELL, OrderType.LIMIT, 100, 3, StpMode.NONE));
            OrderResult inc = e.modifyOrder("MOD2-USD", "n1", 100, 6);
            check(inc.status() != OrderStatus.REJECTED, "modify increase accepted");
            BalanceSnapshot na = e.getBalance("na", "MOD2");
            check(na.reserved() == 6 && na.available() == 4, "increase freezes extra: " + na);
            OrderResult cross2 = e.submitOrder(req("n3", "nc", "MOD2-USD", Side.BUY, OrderType.LIMIT, 100, 3, StpMode.NONE));
            check(cross2.trades().get(0).sellOrderId().equals("n2"), "increase lost time priority: " + cross2.trades());

            // Modify insufficient balance keeps original unchanged
            e.deposit("nd", "USD", 100);
            OrderResult rejectedMod = e.modifyOrder("MOD2-USD", "n1", 100, 100);
            check(rejectedMod.status() == OrderStatus.REJECTED, "modify insufficient rejected");
            OrderBookSnapshot modBook = e.getOrderBook("MOD2-USD", 5);
            check(modBook.asks().size() == 1 && modBook.asks().get(0).orderCount() == 1
                    && modBook.asks().get(0).totalQuantity() == 6, "original order unchanged after reject");
            check(e.modifyOrder("MOD2-USD", "missing", 100, 1).status() == OrderStatus.REJECTED, "modify missing rejected");
        }
    }

    private static void testConcurrencyIsolation() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("SLOW-USD");
            e.deposit("slow-seller", "SLOW", 100000);
            e.deposit("slow-buyer", "USD", 100_000_000L);
            e.setTradeListener("SLOW-USD", t -> {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ignored) {
                }
            });
            e.submitOrder(req("slow-rest", "slow-seller", "SLOW-USD", Side.SELL, OrderType.LIMIT, 100, 100000, StpMode.NONE));

            AtomicBoolean stop = new AtomicBoolean(false);
            AtomicInteger slowDone = new AtomicInteger();
            Thread slow = new Thread(() -> {
                int i = 0;
                while (!stop.get()) {
                    e.submitOrder(req("slow-t-" + (i++), "slow-buyer", "SLOW-USD", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                    slowDone.incrementAndGet();
                }
            });
            slow.start();
            // Wait until the slow thread is inside the 50ms listener (holding SLOW lock).
            Thread.sleep(80);

            List<String> fastSyms = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                String sym = "FAST" + i + "-USD";
                fastSyms.add(sym);
                e.registerSymbol(sym);
                e.deposit("fast-seller", sym.substring(0, sym.indexOf('-')), 1_000_000);
                e.deposit("fast-buyer", "USD", 100_000_000L);
                e.submitOrder(req("fr-" + i, "fast-seller", sym, Side.SELL, OrderType.LIMIT, 100, 1_000_000, StpMode.NONE));
            }
            long start = System.nanoTime();
            CountDownLatch latch = new CountDownLatch(4);
            int perThread = 200;
            for (int t = 0; t < 4; t++) {
                final int tid = t;
                new Thread(() -> {
                    try {
                        String sym = fastSyms.get(tid);
                        for (int i = 0; i < perThread; i++) {
                            e.submitOrder(req("f-" + tid + "-" + i, "fast-buyer", sym, Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                        }
                    } finally {
                        latch.countDown();
                    }
                }).start();
            }
            latch.await();
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            stop.set(true);
            slow.join(5000);
            check(elapsedMs < 300, "fast symbols blocked by slow listener: " + elapsedMs + "ms");
            check(slowDone.get() > 0, "slow listener should have been exercised");
        }
    }

    private static void testThroughputAndConservation() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            int symbols = 8;
            int threads = 8;
            int perThread = 3000;
            long totalUsdDeposit = 0;
            for (int s = 0; s < symbols; s++) {
                String base = "S" + s;
                String sym = base + "-USD";
                e.registerSymbol(sym);
                e.deposit("user" + s, base, 1_000_000_000L);
                e.deposit("user" + s, "USD", 1_000_000_000_000L);
                totalUsdDeposit += 1_000_000_000_000L;
            }
            long start = System.nanoTime();
            CountDownLatch latch = new CountDownLatch(threads);
            List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                new Thread(() -> {
                    try {
                        String sym = "S" + tid + "-USD";
                        String user = "user" + tid;
                        List<String> live = new ArrayList<>();
                        java.util.Random rnd = new java.util.Random(1234 + tid);
                        long seq = 0;
                        for (int i = 0; i < perThread; i++) {
                            int kind = rnd.nextInt(10);
                            long price = 100 + rnd.nextInt(5);
                            long qty = 1 + rnd.nextInt(5);
                            String id = "o-" + tid + "-" + (seq++);
                            if (kind < 4) {
                                OrderResult r = e.submitOrder(req(id, user, sym, Side.BUY, OrderType.LIMIT, price, qty, StpMode.NONE));
                                if (r.status() == OrderStatus.OPEN || r.status() == OrderStatus.PARTIAL) live.add(id);
                            } else if (kind < 8) {
                                OrderResult r = e.submitOrder(req(id, user, sym, Side.SELL, OrderType.LIMIT, price, qty, StpMode.NONE));
                                if (r.status() == OrderStatus.OPEN || r.status() == OrderStatus.PARTIAL) live.add(id);
                            } else if (kind == 8) {
                                e.submitOrder(req(id, user, sym, rnd.nextBoolean() ? Side.BUY : Side.SELL, OrderType.IOC,
                                        price, qty, StpMode.NONE));
                            } else if (!live.isEmpty()) {
                                String cid = live.remove(rnd.nextInt(live.size()));
                                e.cancelOrder(sym, cid);
                            }
                        }
                    } catch (Throwable ex) {
                        errors.add(ex);
                    } finally {
                        latch.countDown();
                    }
                }).start();
            }
            latch.await();
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            check(errors.isEmpty(), "throughput errors: " + errors);
            check(elapsedMs < 2000, "throughput too slow: " + elapsedMs + "ms");

            long totalUsd = 0;
            for (int s = 0; s < symbols; s++) {
                String base = "S" + s;
                BalanceSnapshot b = e.getBalance("user" + s, base);
                BalanceSnapshot u = e.getBalance("user" + s, "USD");
                check(b.available() >= 0 && b.reserved() >= 0, "negative base balance");
                check(u.available() >= 0 && u.reserved() >= 0, "negative usd balance");
                check(b.available() + b.reserved() == 1_000_000_000L, "base conservation symbol " + s);
                totalUsd += u.available() + u.reserved();
            }
            check(totalUsd == totalUsdDeposit, "usd conservation: " + totalUsd + " vs " + totalUsdDeposit);
            for (int s = 0; s < symbols; s++) {
                OrderBookSnapshot snap = e.getOrderBook("S" + s + "-USD", 1000);
                for (BookLevel lvl : snap.bids()) {
                    check(lvl.totalQuantity() > 0 && lvl.orderCount() > 0, "empty bid level left");
                }
                for (BookLevel lvl : snap.asks()) {
                    check(lvl.totalQuantity() > 0 && lvl.orderCount() > 0, "empty ask level left");
                }
            }
        }
    }

    private static void testWalReplay() throws Exception {
        Path wal = Files.createTempFile("matching-wal-", ".bin");
        Files.deleteIfExists(wal);
        String digestBefore;
        BalanceSnapshot aUsdBefore, aBtcBefore;
        OrderBookSnapshot bookBefore;
        try (MatchingEngine e = new MatchingEngine(wal)) {
            e.registerSymbol("BTC-USD");
            e.registerSymbol("ETH-USD");
            e.deposit("alice", "USD", 100000);
            e.deposit("alice", "BTC", 10);
            e.deposit("bob", "USD", 100000);
            e.deposit("bob", "BTC", 10);
            e.deposit("bob", "ETH", 20);
            e.submitOrder(req("w1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            e.submitOrder(req("w2", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 101, 3, StpMode.NONE));
            e.submitOrder(req("w3", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 4, StpMode.NONE));
            e.submitOrder(req("w4", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 99, 2, StpMode.NONE));
            e.modifyOrder("BTC-USD", "w4", 99, 1);
            e.modifyOrder("BTC-USD", "w4", 100, 3);
            e.cancelOrder("BTC-USD", "w1");
            e.submitOrder(req("w5", "bob", "ETH-USD", Side.SELL, OrderType.LIMIT, 10, 5, StpMode.NONE));
            e.submitOrder(req("w6", "alice", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 9, 2, StpMode.NONE));
            e.submitOrder(req("w7", "alice", "ETH-USD", Side.BUY, OrderType.FOK, 10, 6, StpMode.NONE));
            e.submitOrder(req("w8", "alice", "ETH-USD", Side.BUY, OrderType.IOC, 10, 2, StpMode.NONE));
            digestBefore = e.getStateDigest();
            aUsdBefore = e.getBalance("alice", "USD");
            aBtcBefore = e.getBalance("alice", "BTC");
            bookBefore = e.getOrderBook("BTC-USD", 10);
            check(!digestBefore.equals("prototype"), "digest should be real");
        }
        try (MatchingEngine e2 = new MatchingEngine(wal)) {
            check(digestBefore.equals(e2.getStateDigest()), "digest mismatch after replay");
            check(aUsdBefore.equals(e2.getBalance("alice", "USD")), "usd mismatch");
            check(aBtcBefore.equals(e2.getBalance("alice", "BTC")), "btc mismatch");
            check(bookBefore.equals(e2.getOrderBook("BTC-USD", 10)), "book mismatch: "
                    + bookBefore + " vs " + e2.getOrderBook("BTC-USD", 10));
            // Continue operating after replay and replay again.
            e2.submitOrder(req("w9", "alice", "BTC-USD", Side.SELL, OrderType.LIMIT, 200, 1, StpMode.NONE));
        }
        try (MatchingEngine e3 = new MatchingEngine(wal)) {
            boolean found = false;
            for (BookLevel lvl : e3.getOrderBook("BTC-USD", 10).asks()) {
                if (lvl.priceTicks() == 200 && lvl.totalQuantity() == 1) found = true;
            }
            check(found, "continued WAL state: " + e3.getOrderBook("BTC-USD", 10));
        }
        Files.deleteIfExists(wal);
    }

    private static void testSaga() {
        // Retry succeeds on total attempts = 1 + maxRetries
        SagaOrchestrator retryOrch = new SagaOrchestrator(null, 2);
        AtomicInteger attempts = new AtomicInteger();
        SagaStep flaky = new SagaStep() {
            public String name() { return "flaky"; }
            public void execute(String id) throws Exception {
                if (attempts.incrementAndGet() < 3) throw new Exception("transient");
            }
            public void compensate(String id) {}
        };
        check(retryOrch.executeSaga("s-retry", List.of(flaky)) == SagaStatus.COMPLETED, "retry should complete");
        check(attempts.get() == 3, "attempts should be 3: " + attempts.get());

        // Exhaust retries then compensate in reverse order.
        SagaOrchestrator failOrch = new SagaOrchestrator(null, 1);
        List<String> events = new ArrayList<>();
        List<SagaStep> steps = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final int idx = i;
            steps.add(new SagaStep() {
                public String name() { return "step" + idx; }
                public void execute(String id) {
                    events.add("exec" + idx);
                    if (idx == 2) throw new RuntimeException("permanent");
                }
                public void compensate(String id) {
                    events.add("comp" + idx);
                }
            });
        }
        check(failOrch.executeSaga("s-fail", steps) == SagaStatus.COMPENSATED, "should compensate");
        check(failOrch.getStatus("s-fail") == SagaStatus.COMPENSATED, "status compensated");
        // step2 execute attempted 2 times; compensation order step1 then step0 (failed step2 not compensated)
        check(Collections.frequency(events, "exec2") == 2, "failed step attempts: " + events);
        check(events.indexOf("comp1") < events.indexOf("comp0"), "reverse compensation: " + events);
        check(!events.contains("comp2"), "failed step must not compensate");
        int eventCount = events.size();
        check(failOrch.executeSaga("s-fail", steps) == SagaStatus.COMPENSATED, "idempotent status");
        check(events.size() == eventCount, "idempotent should not re-run steps");
        check(failOrch.getStatus("unknown") == null, "unknown status null");

        // Crash recovery mid-compensation.
        try {
            Path log = Files.createTempFile("saga-log-", ".bin");
            Files.deleteIfExists(log);
            List<String> beforeCrash = new ArrayList<>();
            List<SagaStep> crashSteps = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                final int idx = i;
                crashSteps.add(new SagaStep() {
                    public String name() { return "cs" + idx; }
                    public void execute(String id) {
                        beforeCrash.add("exec" + idx);
                        if (idx == 2) throw new RuntimeException("fail");
                    }
                    public void compensate(String id) {
                        if (idx == 1) {
                            beforeCrash.add("comp" + idx);
                            return;
                        }
                        if (idx == 0) {
                            beforeCrash.add("crash-comp" + idx);
                            throw new RuntimeException("simulated crash");
                        }
                    }
                });
            }
            SagaOrchestrator orch = new SagaOrchestrator(log, 0);
            boolean crashed = false;
            try {
                orch.executeSaga("s-crash", crashSteps);
            } catch (RuntimeException ex) {
                crashed = true;
            }
            check(crashed, "compensation crash should propagate");
            check(beforeCrash.contains("comp1"), "step2(index1) compensated before crash: " + beforeCrash);

            List<String> afterCrash = new ArrayList<>();
            List<SagaStep> resumeSteps = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                final int idx = i;
                resumeSteps.add(new SagaStep() {
                    public String name() { return "rs" + idx; }
                    public void execute(String id) { afterCrash.add("exec" + idx); }
                    public void compensate(String id) { afterCrash.add("comp" + idx); }
                });
            }
            SagaOrchestrator restarted = new SagaOrchestrator(log, 0);
            Map<String, SagaStatus> resumed = restarted.resumePendingSagas(Map.of("s-crash", resumeSteps));
            check(resumed.get("s-crash") == SagaStatus.COMPENSATED, "resumed to COMPENSATED: " + resumed);
            check(restarted.getStatus("s-crash") == SagaStatus.COMPENSATED, "status after resume");
            check(afterCrash.equals(List.of("comp0")), "only missing compensation rerun: " + afterCrash);
            Map<String, SagaStatus> secondResume = new SagaOrchestrator(log, 0)
                    .resumePendingSagas(Map.of("s-crash", resumeSteps));
            check(secondResume.isEmpty(), "terminal saga not resumed again: " + secondResume);
            Files.deleteIfExists(log);
        } catch (Exception ex) {
            throw new RuntimeException(ex);
        }

        // Crash during execution (unchecked Error) -> resume compensates completed steps.
        try {
            Path log = Files.createTempFile("saga-log2-", ".bin");
            Files.deleteIfExists(log);
            SagaOrchestrator orch = new SagaOrchestrator(log, 0);
            List<String> trace = new ArrayList<>();
            SagaStep s1 = new SagaStep() {
                public String name() { return "a"; }
                public void execute(String id) { trace.add("exec-a"); }
                public void compensate(String id) { trace.add("comp-a"); }
            };
            SagaStep s2 = new SagaStep() {
                public String name() { return "b"; }
                public void execute(String id) { throw new AssertionError("boom"); }
                public void compensate(String id) { trace.add("comp-b"); }
            };
            boolean crashed = false;
            try {
                orch.executeSaga("s-exec-crash", List.of(s1, s2));
            } catch (AssertionError err) {
                crashed = true;
            }
            check(crashed, "execute crash propagates");
            check(orch.getStatus("s-exec-crash") == SagaStatus.RUNNING, "status running after crash");
            SagaOrchestrator restarted = new SagaOrchestrator(log, 0);
            Map<String, SagaStatus> resumed = restarted.resumePendingSagas(Map.of("s-exec-crash", List.of(s1, s2)));
            check(resumed.get("s-exec-crash") == SagaStatus.COMPENSATED, "execution crash recovered");
            check(trace.equals(List.of("exec-a", "comp-a")), "only executed step compensated: " + trace);
            Files.deleteIfExists(log);
        } catch (Exception ex) {
            throw new RuntimeException(ex);
        }
    }
}
