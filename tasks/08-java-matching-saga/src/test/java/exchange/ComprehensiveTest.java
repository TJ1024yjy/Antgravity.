package exchange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class ComprehensiveTest {
    private static final class SimulatedCrashError extends Error {
        SimulatedCrashError(String msg) {
            super(msg);
        }
    }

    public static void main(String[] args) throws Exception {
        testPriceTimePriorityAndPriceImprovement();
        testOrderTypesIocFokPostOnlyMarket();
        testStpModesAndFokInteractions();
        testCancelAndModifyPriority();
        testInputValidationAndEdgeCases();
        testSlowListenerSymbolIsolation();
        testHighThroughputAndConservation(false);
        testHighThroughputAndConservation(true);
        testWalDeterministicReplayAndCorruption();
        testSagaHappyRetryReverseAndIdempotency();
        testSagaCrashRecoveryMidForwardAndMidCompensate();
        testSagaConcurrencyAndFailure();
        System.out.println("ALL_COMPREHENSIVE_TESTS_PASSED");
    }

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }

    private static void checkEq(Object actual, Object expected, String msg) {
        if (!java.util.Objects.equals(actual, expected)) {
            throw new AssertionError(msg + " (expected=" + expected + ", actual=" + actual + ")");
        }
    }

    private static void testPriceTimePriorityAndPriceImprovement() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("BTC-USD");
            e.deposit("alice", "USD", 10_000);
            e.deposit("bob", "BTC", 10);
            e.deposit("carol", "BTC", 10);
            e.deposit("dave", "BTC", 10);

            List<Trade> hookTrades = Collections.synchronizedList(new ArrayList<>());
            e.setTradeListener("BTC-USD", hookTrades::add);

            // Sell resting orders: bob @ 100 (qty 3), carol @ 100 (qty 4), dave @ 98 (qty 2)
            checkEq(e.submitOrder(new OrderRequest("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 3, StpMode.NONE)).status(), OrderStatus.OPEN, "s1 open");
            checkEq(e.submitOrder(new OrderRequest("s2", "carol", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 4, StpMode.NONE)).status(), OrderStatus.OPEN, "s2 open");
            checkEq(e.submitOrder(new OrderRequest("s3", "dave", "BTC-USD", Side.SELL, OrderType.LIMIT, 98, 2, StpMode.NONE)).status(), OrderStatus.OPEN, "s3 open");

            // Check book snapshot ordering (asks ascending, depth limited)
            OrderBookSnapshot snap = e.getOrderBook("BTC-USD", 1);
            checkEq(snap.asks().size(), 1, "depth 1 asks");
            checkEq(snap.asks().get(0), new BookLevel(98, 2, 1), "best ask");

            OrderBookSnapshot full = e.getOrderBook("BTC-USD", 10);
            checkEq(full.asks(), List.of(new BookLevel(98, 2, 1), new BookLevel(100, 7, 2)), "full asks");

            // Alice buys LIMIT 105 qty 6: must fill dave(2@98), bob(3@100), carol(1@100)
            OrderResult buy = e.submitOrder(new OrderRequest("b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 6, StpMode.NONE));
            checkEq(buy.status(), OrderStatus.FILLED, "buy filled");
            checkEq(buy.filledQty(), 6L, "buy filledQty");
            checkEq(buy.remainingQty(), 0L, "buy rem");
            checkEq(buy.trades().size(), 3, "3 trades");
            checkEq(buy.trades().get(0).sellerId(), "dave", "t0 seller");
            checkEq(buy.trades().get(0).priceTicks(), 98L, "t0 price");
            checkEq(buy.trades().get(0).quantity(), 2L, "t0 qty");
            checkEq(buy.trades().get(1).sellerId(), "bob", "t1 seller FIFO");
            checkEq(buy.trades().get(1).priceTicks(), 100L, "t1 price");
            checkEq(buy.trades().get(1).quantity(), 3L, "t1 qty");
            checkEq(buy.trades().get(2).sellerId(), "carol", "t2 seller FIFO");
            checkEq(buy.trades().get(2).priceTicks(), 100L, "t2 price");
            checkEq(buy.trades().get(2).quantity(), 1L, "t2 qty");
            checkEq(hookTrades.size(), 3, "hook received 3 trades");

            // Actual spent = 2*98 + 4*100 = 596. Reserved = 6*105 = 630. Price improvement 34 refunded immediately.
            checkEq(e.getBalance("alice", "USD"), new BalanceSnapshot(10_000 - 596, 0), "alice USD");
            checkEq(e.getBalance("alice", "BTC"), new BalanceSnapshot(6, 0), "alice BTC");
            checkEq(e.getBalance("dave", "USD"), new BalanceSnapshot(196, 0), "dave USD");
            checkEq(e.getBalance("dave", "BTC"), new BalanceSnapshot(8, 0), "dave BTC");
            checkEq(e.getBalance("bob", "USD"), new BalanceSnapshot(300, 0), "bob USD");
            checkEq(e.getBalance("bob", "BTC"), new BalanceSnapshot(7, 0), "bob BTC");
            checkEq(e.getBalance("carol", "USD"), new BalanceSnapshot(100, 0), "carol USD");
            checkEq(e.getBalance("carol", "BTC"), new BalanceSnapshot(6, 3), "carol BTC");

            // Remaining ask: carol 3@100
            checkEq(e.getOrderBook("BTC-USD", 5).asks(), List.of(new BookLevel(100, 3, 1)), "remaining ask");

            // Alice tries to buy LIMIT 105 qty 1 with only 100 USD available (must reject even though ask is 100!)
            e.deposit("eve", "USD", 100);
            OrderResult rej = e.submitOrder(new OrderRequest("b2", "eve", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 1, StpMode.NONE));
            checkEq(rej.status(), OrderStatus.REJECTED, "insufficient for limit price");
            checkEq(e.getBalance("eve", "USD"), new BalanceSnapshot(100, 0), "eve unchanged");
            checkEq(e.getOrderBook("BTC-USD", 5).asks(), List.of(new BookLevel(100, 3, 1)), "book unchanged");
        }
        System.out.println("PASS: testPriceTimePriorityAndPriceImprovement");
    }

    private static void testOrderTypesIocFokPostOnlyMarket() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("ETH-USD");
            e.deposit("seller", "ETH", 100);
            e.deposit("buyer", "USD", 10_000);
            e.deposit("poor", "USD", 250);

            e.submitOrder(new OrderRequest("s1", "seller", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 4, StpMode.NONE));
            e.submitOrder(new OrderRequest("s2", "seller", "ETH-USD", Side.SELL, OrderType.LIMIT, 110, 4, StpMode.NONE));

            // POST_ONLY crossing best ask -> REJECTED
            checkEq(e.submitOrder(new OrderRequest("po1", "buyer", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 100, 1, StpMode.NONE)).status(), OrderStatus.REJECTED, "post-only cross");
            checkEq(e.submitOrder(new OrderRequest("po2", "buyer", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 105, 1, StpMode.NONE)).status(), OrderStatus.REJECTED, "post-only deep cross");
            checkEq(e.getBalance("buyer", "USD"), new BalanceSnapshot(10_000, 0), "buyer untouched after PO reject");

            // POST_ONLY non-crossing -> OPEN
            OrderResult po3 = e.submitOrder(new OrderRequest("po3", "buyer", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 99, 2, StpMode.NONE));
            checkEq(po3.status(), OrderStatus.OPEN, "post-only open");
            checkEq(e.getBalance("buyer", "USD"), new BalanceSnapshot(10_000 - 198, 198), "buyer reserved");

            // FOK insufficient liquidity (wants 5 @ 105, only 4 available @ <= 105) -> REJECTED, book untouched
            OrderResult fok1 = e.submitOrder(new OrderRequest("f1", "buyer", "ETH-USD", Side.BUY, OrderType.FOK, 105, 5, StpMode.NONE));
            checkEq(fok1.status(), OrderStatus.REJECTED, "fok insufficient");
            checkEq(e.getOrderBook("ETH-USD", 5).asks(), List.of(new BookLevel(100, 4, 1), new BookLevel(110, 4, 1)), "fok did not touch book");

            // IOC partial fill: wants 6 @ 105, fills 4 @ 100, cancels 2, refunds completely
            OrderResult ioc1 = e.submitOrder(new OrderRequest("i1", "buyer", "ETH-USD", Side.BUY, OrderType.IOC, 105, 6, StpMode.NONE));
            checkEq(ioc1.status(), OrderStatus.PARTIAL, "ioc partial");
            checkEq(ioc1.filledQty(), 4L, "ioc filled 4");
            checkEq(ioc1.remainingQty(), 0L, "ioc rem 0");
            checkEq(e.getBalance("buyer", "USD"), new BalanceSnapshot(10_000 - 198 - 400, 198), "ioc refund + improvement");
            checkEq(e.getOrderBook("ETH-USD", 5).bids(), List.of(new BookLevel(99, 2, 1)), "ioc not resting");

            // IOC zero fill -> CANCELED
            OrderResult ioc2 = e.submitOrder(new OrderRequest("i2", "buyer", "ETH-USD", Side.BUY, OrderType.IOC, 105, 2, StpMode.NONE));
            checkEq(ioc2.status(), OrderStatus.CANCELED, "ioc zero fill");
            checkEq(ioc2.filledQty(), 0L, "ioc 0");
            checkEq(e.getBalance("buyer", "USD"), new BalanceSnapshot(10_000 - 198 - 400, 198), "ioc zero unchanged");

            // MARKET BUY with insufficient balance (needs 4*110 = 440, poor has 250) -> REJECTED
            OrderResult mktFail = e.submitOrder(new OrderRequest("m0", "poor", "ETH-USD", Side.BUY, OrderType.MARKET, 0, 4, StpMode.NONE));
            checkEq(mktFail.status(), OrderStatus.REJECTED, "market buy insufficient funds");
            checkEq(e.getBalance("poor", "USD"), new BalanceSnapshot(250, 0), "poor untouched");
            checkEq(e.getOrderBook("ETH-USD", 5).asks(), List.of(new BookLevel(110, 4, 1)), "asks untouched");

            // FOK exact fill: buyer buys 4 @ 110 -> FILLED
            OrderResult fok2 = e.submitOrder(new OrderRequest("f2", "buyer", "ETH-USD", Side.BUY, OrderType.FOK, 110, 4, StpMode.NONE));
            checkEq(fok2.status(), OrderStatus.FILLED, "fok exact fill");
            checkEq(fok2.filledQty(), 4L, "fok filled 4");
            checkEq(e.getOrderBook("ETH-USD", 5).asks().size(), 0, "asks empty");

            // MARKET SELL sweeping partial book (asks=empty, bid=2@99), qty=5 -> fills 2, cancels 3
            OrderResult mktSell = e.submitOrder(new OrderRequest("ms1", "seller", "ETH-USD", Side.SELL, OrderType.MARKET, 0, 5, StpMode.NONE));
            checkEq(mktSell.status(), OrderStatus.PARTIAL, "market sell partial");
            checkEq(mktSell.filledQty(), 2L, "market sell filled 2");
            checkEq(mktSell.remainingQty(), 0L, "market sell rem 0");
            checkEq(e.getBalance("seller", "ETH"), new BalanceSnapshot(90, 0), "seller ETH unlocked");

            // MARKET BUY on empty book -> CANCELED
            OrderResult mktEmpty = e.submitOrder(new OrderRequest("me1", "buyer", "ETH-USD", Side.BUY, OrderType.MARKET, 0, 5, StpMode.NONE));
            checkEq(mktEmpty.status(), OrderStatus.CANCELED, "market empty canceled");
            checkEq(mktEmpty.filledQty(), 0L, "market empty filled 0");
        }
        System.out.println("PASS: testOrderTypesIocFokPostOnlyMarket");
    }

    private static void testStpModesAndFokInteractions() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("BTC-USD");
            e.deposit("alice", "BTC", 20);
            e.deposit("alice", "USD", 10_000);
            e.deposit("bob", "BTC", 20);
            e.deposit("carol", "BTC", 20);

            // Asks: bob 3@100, alice 5@102, carol 6@104
            e.submitOrder(new OrderRequest("sb", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 3, StpMode.NONE));
            e.submitOrder(new OrderRequest("sa", "alice", "BTC-USD", Side.SELL, OrderType.LIMIT, 102, 5, StpMode.NONE));
            e.submitOrder(new OrderRequest("sc", "carol", "BTC-USD", Side.SELL, OrderType.LIMIT, 104, 6, StpMode.NONE));

            // FOK + CANCEL_NEWEST: hits alice after bob(3) -> total 3 < 9 -> REJECTED, book untouched!
            OrderResult fokCn = e.submitOrder(new OrderRequest("fcn", "alice", "BTC-USD", Side.BUY, OrderType.FOK, 105, 9, StpMode.CANCEL_NEWEST));
            checkEq(fokCn.status(), OrderStatus.REJECTED, "fok cancel_newest reject");
            checkEq(e.getOrderBook("BTC-USD", 10).asks().size(), 3, "book untouched after fok cn");

            // FOK + CANCEL_OLDEST when remaining liquidity after skipping alice is 3+6=9 < 10 -> REJECTED, alice's order NOT canceled!
            OrderResult fokCoFail = e.submitOrder(new OrderRequest("fcof", "alice", "BTC-USD", Side.BUY, OrderType.FOK, 105, 10, StpMode.CANCEL_OLDEST));
            checkEq(fokCoFail.status(), OrderStatus.REJECTED, "fok cancel_oldest reject");
            checkEq(e.getBalance("alice", "BTC"), new BalanceSnapshot(15, 5), "alice sell still resting");

            // LIMIT + CANCEL_NEWEST: fills bob(3@100), hits alice@102 -> cancels remainder(7) immediately (NOT resting!)
            OrderResult limCn = e.submitOrder(new OrderRequest("lcn", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 10, StpMode.CANCEL_NEWEST));
            checkEq(limCn.status(), OrderStatus.PARTIAL, "limit cn partial");
            checkEq(limCn.filledQty(), 3L, "limit cn filled 3");
            checkEq(limCn.remainingQty(), 0L, "limit cn remainder canceled");
            checkEq(e.getOrderBook("BTC-USD", 10).bids().size(), 0, "limit cn did not rest");
            checkEq(e.getBalance("alice", "USD"), new BalanceSnapshot(9_700, 0), "alice USD refunded");
            checkEq(e.getBalance("alice", "BTC"), new BalanceSnapshot(18, 5), "alice resting sell preserved");

            // FOK + CANCEL_OLDEST when carol has 6 >= 6: cancels alice's resting sell (unlocking 5 BTC), fills carol(6@104)
            OrderResult fokCoOk = e.submitOrder(new OrderRequest("fcoo", "alice", "BTC-USD", Side.BUY, OrderType.FOK, 105, 6, StpMode.CANCEL_OLDEST));
            checkEq(fokCoOk.status(), OrderStatus.FILLED, "fok co filled");
            checkEq(fokCoOk.filledQty(), 6L, "fok co qty 6");
            checkEq(fokCoOk.trades().size(), 1, "fok co 1 trade");
            checkEq(fokCoOk.trades().get(0).sellerId(), "carol", "fok co matched carol");
            checkEq(e.getBalance("alice", "BTC"), new BalanceSnapshot(29, 0), "alice sell unlocked + bought 6");
            checkEq(e.getBalance("alice", "USD"), new BalanceSnapshot(9_700 - 624, 0), "alice USD improved");
            checkEq(e.getOrderBook("BTC-USD", 10).asks().size(), 0, "asks cleared");

            // StpMode.NONE allows self-trade and conserves funds exactly
            e.submitOrder(new OrderRequest("selfS", "alice", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 4, StpMode.NONE));
            OrderResult selfB = e.submitOrder(new OrderRequest("selfB", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 4, StpMode.NONE));
            checkEq(selfB.status(), OrderStatus.FILLED, "self trade allowed with NONE");
            checkEq(e.getBalance("alice", "BTC"), new BalanceSnapshot(29, 0), "self trade BTC conserved");
            checkEq(e.getBalance("alice", "USD"), new BalanceSnapshot(9_700 - 624, 0), "self trade USD conserved");
        }
        System.out.println("PASS: testStpModesAndFokInteractions");
    }

    private static void testCancelAndModifyPriority() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("BTC-USD");
            e.deposit("alice", "USD", 2_000);
            e.deposit("bob", "USD", 2_000);
            e.deposit("seller", "BTC", 20);

            // alice posts b1 @ 100 qty 5 first, bob posts b2 @ 100 qty 5 second
            e.submitOrder(new OrderRequest("b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 100, 5, StpMode.NONE));
            e.submitOrder(new OrderRequest("b2", "bob", "BTC-USD", Side.BUY, OrderType.LIMIT, 100, 5, StpMode.NONE));

            // Reduce b1 from 5 -> 3 at same price: MUST keep priority ahead of b2!
            OrderResult modDown = e.modifyOrder("BTC-USD", "b1", 100, 3);
            checkEq(modDown.status(), OrderStatus.OPEN, "mod down open");
            checkEq(modDown.remainingQty(), 3L, "mod down rem 3");
            checkEq(e.getBalance("alice", "USD"), new BalanceSnapshot(1_700, 300), "mod down refunded 200");

            // Seller sells 3 @ 100 -> must fill alice's b1 first!
            OrderResult s1 = e.submitOrder(new OrderRequest("s1", "seller", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 3, StpMode.NONE));
            checkEq(s1.trades().get(0).buyOrderId(), "b1", "b1 kept FIFO priority after qty reduction");

            // Alice posts b3 @ 100 qty 2 ahead of b4 (carol) @ 100 qty 2
            e.deposit("carol", "USD", 2_000);
            e.submitOrder(new OrderRequest("b3", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 100, 2, StpMode.NONE));
            e.submitOrder(new OrderRequest("b4", "carol", "BTC-USD", Side.BUY, OrderType.LIMIT, 100, 2, StpMode.NONE));

            // b2 is currently head (qty 5), b3 middle (qty 2), b4 tail (qty 2).
            // Modify b3 qty up 2 -> 4 at same price: b3 MUST move to tail behind b4!
            OrderResult modUp = e.modifyOrder("BTC-USD", "b3", 100, 4);
            checkEq(modUp.status(), OrderStatus.OPEN, "mod up open");
            checkEq(modUp.remainingQty(), 4L, "mod up rem 4");
            // Seller sells 7 @ 100 -> fills b2(5) then b4(2) (NOT b3!)
            OrderResult s2 = e.submitOrder(new OrderRequest("s2", "seller", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 7, StpMode.NONE));
            checkEq(s2.trades().get(0).buyOrderId(), "b2", "b2 filled first");
            checkEq(s2.trades().get(1).buyOrderId(), "b4", "b4 filled before modified-up b3");

            // Modify b3 with insufficient funds (alice has 1300 avail, 400 reserved = 1700 total; asks for 1800) -> REJECTED, b3 unchanged!
            OrderResult modFail = e.modifyOrder("BTC-USD", "b3", 100, 18);
            checkEq(modFail.status(), OrderStatus.REJECTED, "mod insufficient funds rejected");
            checkEq(e.getOrderBook("BTC-USD", 5).bids(), List.of(new BookLevel(100, 4, 1)), "b3 unchanged");

            // Resting ask at 105 qty 2; alice modifies b3 from 100 qty 4 to 108 qty 4 -> crosses & fills 2@105, rests 2@108
            e.submitOrder(new OrderRequest("sa", "seller", "BTC-USD", Side.SELL, OrderType.LIMIT, 105, 2, StpMode.NONE));
            OrderResult modCross = e.modifyOrder("BTC-USD", "b3", 108, 4);
            checkEq(modCross.status(), OrderStatus.PARTIAL, "mod cross partial");
            checkEq(modCross.filledQty(), 2L, "mod cross filled 2");
            checkEq(modCross.remainingQty(), 2L, "mod cross rem 2");
            checkEq(modCross.trades().get(0).priceTicks(), 105L, "mod cross maker price");
            // Alice spent 3*100 (s1) + 2*105 (modCross) = 510; resting 2*108 = 216
            checkEq(e.getBalance("alice", "USD"), new BalanceSnapshot(2_000 - 510 - 216, 216), "alice USD after mod cross");

            // Cancel b3 -> true, refund 216; double cancel -> false; modify canceled -> REJECTED
            check(e.cancelOrder("BTC-USD", "b3"), "cancel b3");
            check(!e.cancelOrder("BTC-USD", "b3"), "double cancel false");
            checkEq(e.modifyOrder("BTC-USD", "b3", 100, 1).status(), OrderStatus.REJECTED, "modify canceled rejected");
            checkEq(e.getBalance("alice", "USD"), new BalanceSnapshot(2_000 - 510, 0), "alice USD fully unlocked");
        }
        System.out.println("PASS: testCancelAndModifyPriority");
    }

    private static void testInputValidationAndEdgeCases() {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("BTC-USD");
            e.registerSymbol("BTC-USD"); // idempotent
            e.deposit("u1", "USD", 1_000);
            // Overflow notional
            checkEq(e.submitOrder(new OrderRequest("ov", "u1", "BTC-USD", Side.BUY, OrderType.LIMIT, Long.MAX_VALUE / 2, 10, StpMode.NONE)).status(), OrderStatus.REJECTED, "overflow rejected");
            // Zero/negative qty or price
            checkEq(e.submitOrder(new OrderRequest("zq", "u1", "BTC-USD", Side.BUY, OrderType.LIMIT, 10, 0, StpMode.NONE)).status(), OrderStatus.REJECTED, "zero qty");
            checkEq(e.submitOrder(new OrderRequest("np", "u1", "BTC-USD", Side.BUY, OrderType.LIMIT, -1, 1, StpMode.NONE)).status(), OrderStatus.REJECTED, "neg price");
            // Duplicate active orderId rejected
            checkEq(e.submitOrder(new OrderRequest("dup", "u1", "BTC-USD", Side.BUY, OrderType.LIMIT, 10, 1, StpMode.NONE)).status(), OrderStatus.OPEN, "first open");
            checkEq(e.submitOrder(new OrderRequest("dup", "u1", "BTC-USD", Side.BUY, OrderType.LIMIT, 10, 1, StpMode.NONE)).status(), OrderStatus.REJECTED, "dup rejected");
            checkEq(e.getBalance("u1", "USD"), new BalanceSnapshot(990, 10), "dup did not double reserve");
            // Unknown symbol / zero depth
            checkEq(e.getOrderBook("NOPE-USD", 10).bids().size(), 0, "unknown sym empty");
            checkEq(e.getOrderBook("BTC-USD", 0).bids().size(), 0, "zero depth empty");
            check(!e.cancelOrder("NOPE-USD", "dup"), "cancel unknown sym");
        }
        System.out.println("PASS: testInputValidationAndEdgeCases");
    }

    private static void testSlowListenerSymbolIsolation() throws Exception {
        try (MatchingEngine e = new MatchingEngine()) {
            e.registerSymbol("SLOW-USD");
            String[] fastSyms = {"FAST1-USD", "FAST2-USD", "FAST3-USD", "FAST4-USD"};
            for (String s : fastSyms) {
                e.registerSymbol(s);
            }
            // Deliberately share the same users across SLOW and FAST symbols!
            for (int i = 0; i < 4; i++) {
                e.deposit("maker" + i, "SLOW", 10_000);
                e.deposit("taker" + i, "USD", 100_000_000L);
                for (String s : fastSyms) {
                    String base = s.split("-")[0];
                    e.deposit("maker" + i, base, 10_000);
                }
            }

            AtomicInteger slowCalls = new AtomicInteger();
            CountDownLatch slowStarted = new CountDownLatch(1);
            e.setTradeListener("SLOW-USD", tr -> {
                slowCalls.incrementAndGet();
                slowStarted.countDown();
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            });

            // Seed SLOW-USD asks
            for (int i = 0; i < 20; i++) {
                e.submitOrder(new OrderRequest("slow-s-" + i, "maker" + (i % 4), "SLOW-USD", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
            }

            AtomicBoolean stopSlow = new AtomicBoolean(false);
            ExecutorService pool = Executors.newFixedThreadPool(8);
            List<Future<?>> slowFutures = new ArrayList<>();
            AtomicInteger slowSeq = new AtomicInteger();
            for (int t = 0; t < 2; t++) {
                slowFutures.add(pool.submit(() -> {
                    while (!stopSlow.get()) {
                        int id = slowSeq.getAndIncrement();
                        if (id >= 20) break;
                        e.submitOrder(new OrderRequest("slow-b-" + id, "taker" + (id % 4), "SLOW-USD", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                    }
                }));
            }

            check(slowStarted.await(2, TimeUnit.SECONDS), "slow listener started");

            long startNs = System.nanoTime();
            List<Future<?>> fastFutures = new ArrayList<>();
            for (int s = 0; s < 4; s++) {
                final String sym = fastSyms[s];
                final int idx = s;
                fastFutures.add(pool.submit(() -> {
                    for (int i = 0; i < 100; i++) {
                        e.submitOrder(new OrderRequest("fs-" + idx + "-" + i, "maker" + idx, sym, Side.SELL, OrderType.LIMIT, 50 + (i % 5), 1, StpMode.NONE));
                        e.submitOrder(new OrderRequest("fb-" + idx + "-" + i, "taker" + idx, sym, Side.BUY, OrderType.LIMIT, 50 + (i % 5), 1, StpMode.NONE));
                    }
                }));
            }
            for (Future<?> f : fastFutures) {
                f.get(5, TimeUnit.SECONDS);
            }
            long fastMs = (System.nanoTime() - startNs) / 1_000_000L;

            stopSlow.set(true);
            for (Future<?> f : slowFutures) {
                f.get(5, TimeUnit.SECONDS);
            }
            pool.shutdown();
            pool.awaitTermination(5, TimeUnit.SECONDS);

            System.out.println("SLOW_ISOLATION: 800 fast orders completed in " + fastMs + " ms (slowCalls=" + slowCalls.get() + ")");
            check(fastMs < 300, "Fast symbols stalled by SLOW-USD: " + fastMs + " ms");
            check(slowCalls.get() >= 1, "Slow listener should have fired");
        }
        System.out.println("PASS: testSlowListenerSymbolIsolation");
    }

    private static void testHighThroughputAndConservation(boolean withWal) throws Exception {
        Path wal = withWal ? Files.createTempFile("matching-bench-", ".wal") : null;
        int numThreads = 8;
        int ordersPerThread = 3_200; // 25,600 total orders across 8 symbols
        int numUsers = 16;
        long initialUsdPerUser = 100_000_000L;
        long initialBasePerUser = 1_000_000L;
        String[] symbols = new String[numThreads];
        for (int i = 0; i < numThreads; i++) {
            symbols[i] = "SYM" + i + "-USD";
        }

        try {
            long elapsedMs;
            String digestBefore;
            try (MatchingEngine e = new MatchingEngine(wal)) {
                for (String sym : symbols) {
                    e.registerSymbol(sym);
                }
                for (int u = 0; u < numUsers; u++) {
                    String uid = "u" + u;
                    e.deposit(uid, "USD", initialUsdPerUser);
                    for (int s = 0; s < numThreads; s++) {
                        e.deposit(uid, "SYM" + s, initialBasePerUser);
                    }
                }

                ExecutorService pool = Executors.newFixedThreadPool(numThreads);
                CountDownLatch start = new CountDownLatch(1);
                List<Future<?>> futures = new ArrayList<>();
                AtomicLong totalOps = new AtomicLong();

                for (int t = 0; t < numThreads; t++) {
                    final int tid = t;
                    final String sym = symbols[t];
                    futures.add(pool.submit(() -> {
                        Random rng = new Random(42L + tid * 1009L);
                        try {
                            start.await();
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        List<String> openIds = new ArrayList<>(64);
                        for (int i = 0; i < ordersPerThread; i++) {
                            int r = rng.nextInt(10);
                            if (r < 2 && !openIds.isEmpty()) {
                                String cid = openIds.remove(openIds.size() - 1);
                                e.cancelOrder(sym, cid);
                            } else {
                                String oid = "o-" + tid + "-" + i;
                                String uid = "u" + rng.nextInt(numUsers);
                                Side side = rng.nextBoolean() ? Side.BUY : Side.SELL;
                                OrderType type = (r == 2 || r == 3) ? OrderType.IOC : OrderType.LIMIT;
                                long price = 95 + rng.nextInt(11);
                                long qty = 1 + rng.nextInt(5);
                                OrderResult res = e.submitOrder(new OrderRequest(oid, uid, sym, side, type, price, qty, StpMode.CANCEL_NEWEST));
                                if (res.status() == OrderStatus.OPEN || res.status() == OrderStatus.PARTIAL && res.remainingQty() > 0) {
                                    if (openIds.size() < 64) {
                                        openIds.add(oid);
                                    }
                                }
                            }
                            totalOps.incrementAndGet();
                        }
                    }));
                }

                long t0 = System.nanoTime();
                start.countDown();
                for (Future<?> f : futures) {
                    f.get(30, TimeUnit.SECONDS);
                }
                elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
                pool.shutdown();
                pool.awaitTermination(5, TimeUnit.SECONDS);

                // Verify exact conservation across all assets and non-negative invariants
                verifyConservation(e, numUsers, numThreads, initialUsdPerUser, initialBasePerUser);
                digestBefore = e.getStateDigest();
                System.out.println("THROUGHPUT(wal=" + withWal + "): " + totalOps.get() + " ops in " + elapsedMs + " ms");
                check(elapsedMs < 2000, "Throughput SLA exceeded (wal=" + withWal + "): " + elapsedMs + " ms");
            }

            if (withWal) {
                try (MatchingEngine replayed = new MatchingEngine(wal)) {
                    verifyConservation(replayed, numUsers, numThreads, initialUsdPerUser, initialBasePerUser);
                    checkEq(replayed.getStateDigest(), digestBefore, "WAL replay digest mismatch after concurrent bench");
                }
            }
        } finally {
            if (wal != null) {
                Files.deleteIfExists(wal);
            }
        }
        System.out.println("PASS: testHighThroughputAndConservation(wal=" + withWal + ")");
    }

    private static void verifyConservation(MatchingEngine e, int numUsers, int numSymbols,
                                           long initialUsdPerUser, long initialBasePerUser) {
        long sumUsd = 0;
        for (int u = 0; u < numUsers; u++) {
            BalanceSnapshot bs = e.getBalance("u" + u, "USD");
            check(bs.available() >= 0 && bs.reserved() >= 0, "negative USD for u" + u);
            sumUsd += bs.available() + bs.reserved();
        }
        checkEq(sumUsd, initialUsdPerUser * numUsers, "USD conservation violated");

        for (int s = 0; s < numSymbols; s++) {
            String base = "SYM" + s;
            long sumBase = 0;
            for (int u = 0; u < numUsers; u++) {
                BalanceSnapshot bs = e.getBalance("u" + u, base);
                check(bs.available() >= 0 && bs.reserved() >= 0, "negative " + base + " for u" + u);
                sumBase += bs.available() + bs.reserved();
            }
            checkEq(sumBase, initialBasePerUser * numUsers, base + " conservation violated");

            OrderBookSnapshot snap = e.getOrderBook(base + "-USD", 100);
            for (int i = 1; i < snap.bids().size(); i++) {
                check(snap.bids().get(i - 1).priceTicks() > snap.bids().get(i).priceTicks(), "bids not strictly descending");
            }
            for (int i = 1; i < snap.asks().size(); i++) {
                check(snap.asks().get(i - 1).priceTicks() < snap.asks().get(i).priceTicks(), "asks not strictly ascending");
            }
            if (!snap.bids().isEmpty() && !snap.asks().isEmpty()) {
                check(snap.bids().get(0).priceTicks() < snap.asks().get(0).priceTicks(), "crossed book detected");
            }
            for (BookLevel lvl : snap.bids()) {
                check(lvl.totalQuantity() > 0 && lvl.orderCount() > 0, "invalid bid level");
            }
            for (BookLevel lvl : snap.asks()) {
                check(lvl.totalQuantity() > 0 && lvl.orderCount() > 0, "invalid ask level");
            }
        }
    }

    private static void testWalDeterministicReplayAndCorruption() throws Exception {
        Path wal = Files.createTempFile("matching-replay-", ".wal");
        try {
            String digest1;
            OrderBookSnapshot btcBook1, ethBook1;
            BalanceSnapshot aUsd1, aBtc1, bUsd1, bBtc1;
            try (MatchingEngine e = new MatchingEngine(wal)) {
                e.registerSymbol("BTC-USD");
                e.registerSymbol("ETH-USD");
                e.deposit("alice", "USD", 50_000);
                e.deposit("bob", "BTC", 10);
                e.deposit("bob", "ETH", 20);
                e.submitOrder(new OrderRequest("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
                e.submitOrder(new OrderRequest("s2", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 110, 5, StpMode.NONE));
                e.submitOrder(new OrderRequest("b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 3, StpMode.NONE));
                e.submitOrder(new OrderRequest("b2", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 95, 4, StpMode.NONE));
                e.modifyOrder("BTC-USD", "b2", 95, 2);
                e.modifyOrder("BTC-USD", "b2", 96, 3);
                e.cancelOrder("BTC-USD", "s2");
                e.submitOrder(new OrderRequest("e1", "bob", "ETH-USD", Side.SELL, OrderType.POST_ONLY, 200, 8, StpMode.NONE));
                e.submitOrder(new OrderRequest("e2", "alice", "ETH-USD", Side.BUY, OrderType.FOK, 200, 3, StpMode.NONE));
                e.submitOrder(new OrderRequest("e3", "alice", "ETH-USD", Side.BUY, OrderType.MARKET, 0, 2, StpMode.NONE));

                digest1 = e.getStateDigest();
                btcBook1 = e.getOrderBook("BTC-USD", 10);
                ethBook1 = e.getOrderBook("ETH-USD", 10);
                aUsd1 = e.getBalance("alice", "USD");
                aBtc1 = e.getBalance("alice", "BTC");
                bUsd1 = e.getBalance("bob", "USD");
                bBtc1 = e.getBalance("bob", "BTC");
            }

            // Append simulated torn tail bytes to WAL
            Files.write(wal, new byte[]{0, 0, 0, 50, 1, 2, 3, 4, 9, 8, 7}, StandardOpenOption.APPEND);

            try (MatchingEngine e2 = new MatchingEngine(wal)) {
                checkEq(e2.getStateDigest(), digest1, "digest mismatch after replay + torn tail");
                checkEq(e2.getOrderBook("BTC-USD", 10), btcBook1, "BTC book mismatch");
                checkEq(e2.getOrderBook("ETH-USD", 10), ethBook1, "ETH book mismatch");
                checkEq(e2.getBalance("alice", "USD"), aUsd1, "alice USD mismatch");
                checkEq(e2.getBalance("alice", "BTC"), aBtc1, "alice BTC mismatch");
                checkEq(e2.getBalance("bob", "USD"), bUsd1, "bob USD mismatch");
                checkEq(e2.getBalance("bob", "BTC"), bBtc1, "bob BTC mismatch");

                // Continue writing after truncation and replay a third time
                e2.submitOrder(new OrderRequest("b3", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 99, 1, StpMode.NONE));
                digest1 = e2.getStateDigest();
            }

            try (MatchingEngine e3 = new MatchingEngine(wal)) {
                checkEq(e3.getStateDigest(), digest1, "digest mismatch on third open");
            }
        } finally {
            Files.deleteIfExists(wal);
        }
        System.out.println("PASS: testWalDeterministicReplayAndCorruption");
    }

    private static void testSagaHappyRetryReverseAndIdempotency() throws Exception {
        Path log = Files.createTempFile("saga-basic-", ".log");
        try {
            SagaOrchestrator orch = new SagaOrchestrator(log, 2);
            List<String> events = Collections.synchronizedList(new ArrayList<>());
            AtomicInteger s2Attempts = new AtomicInteger();

            List<SagaStep> happySteps = List.of(
                    recordingStep("s1", events, 0, false),
                    new SagaStep() {
                        @Override public String name() { return "s2"; }
                        @Override public void execute(String id) throws Exception {
                            int n = s2Attempts.incrementAndGet();
                            events.add("exec:s2:" + n);
                            if (n < 3) throw new RuntimeException("transient " + n);
                        }
                        @Override public void compensate(String id) { events.add("comp:s2"); }
                    },
                    recordingStep("s3", events, 0, false)
            );
            checkEq(orch.executeSaga("happy-1", happySteps), SagaStatus.COMPLETED, "happy completed");
            checkEq(s2Attempts.get(), 3, "1 initial + 2 retries = 3");
            checkEq(events, List.of("exec:s1", "exec:s2:1", "exec:s2:2", "exec:s2:3", "exec:s3"), "happy order");

            // Idempotent repeat
            events.clear();
            checkEq(orch.executeSaga("happy-1", happySteps), SagaStatus.COMPLETED, "happy idempotent");
            checkEq(events.size(), 0, "happy must not re-run");

            // Failure at step 3 (index 2) after 3 attempts -> compensate step 2, step 1 in strict reverse order
            List<String> compEvents = Collections.synchronizedList(new ArrayList<>());
            AtomicInteger failAttempts = new AtomicInteger();
            List<SagaStep> failSteps = List.of(
                    recordingStep("step1", compEvents, 0, false),
                    recordingStep("step2", compEvents, 0, false),
                    new SagaStep() {
                        @Override public String name() { return "step3"; }
                        @Override public void execute(String id) {
                            failAttempts.incrementAndGet();
                            compEvents.add("exec:step3");
                            throw new RuntimeException("permanent");
                        }
                        @Override public void compensate(String id) { compEvents.add("comp:step3"); }
                    },
                    recordingStep("step4", compEvents, 0, false)
            );
            checkEq(orch.executeSaga("fail-1", failSteps), SagaStatus.COMPENSATED, "compensated status");
            checkEq(failAttempts.get(), 3, "step3 retried 2 times (3 total)");
            checkEq(compEvents, List.of(
                    "exec:step1", "exec:step2", "exec:step3", "exec:step3", "exec:step3",
                    "comp:step2", "comp:step1"
            ), "strict reverse compensation without failed step");

            // Reload fresh orchestrator -> terminal idempotency preserved across restart
            SagaOrchestrator reloaded = new SagaOrchestrator(log, 2);
            checkEq(reloaded.getStatus("happy-1"), SagaStatus.COMPLETED, "reloaded happy");
            checkEq(reloaded.getStatus("fail-1"), SagaStatus.COMPENSATED, "reloaded fail");
            compEvents.clear();
            checkEq(reloaded.executeSaga("fail-1", failSteps), SagaStatus.COMPENSATED, "reloaded fail idempotent");
            checkEq(compEvents.size(), 0, "reloaded must not re-run");
        } finally {
            Files.deleteIfExists(log);
        }
        System.out.println("PASS: testSagaHappyRetryReverseAndIdempotency");
    }

    private static void testSagaCrashRecoveryMidForwardAndMidCompensate() throws Exception {
        Path log = Files.createTempFile("saga-crash-", ".log");
        try {
            // 1. Crash mid-compensation: step1, step2 completed; step3 fails; comp(step2) succeeds; comp(step1) crashes with Error
            List<String> events1 = new ArrayList<>();
            List<SagaStep> crashCompSteps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "step1"; }
                        @Override public void execute(String id) { events1.add("exec:1"); }
                        @Override public void compensate(String id) {
                            events1.add("comp:1:crash");
                            throw new SimulatedCrashError("crash during comp 1");
                        }
                    },
                    recordingStep("step2", events1, 0, false),
                    new SagaStep() {
                        @Override public String name() { return "step3"; }
                        @Override public void execute(String id) {
                            events1.add("exec:3:fail");
                            throw new RuntimeException("step3 failed");
                        }
                        @Override public void compensate(String id) { events1.add("comp:3"); }
                    }
            );
            SagaOrchestrator o1 = new SagaOrchestrator(log, 1);
            boolean crashed = false;
            try {
                o1.executeSaga("crash-comp", crashCompSteps);
            } catch (SimulatedCrashError err) {
                crashed = true;
            }
            check(crashed, "expected simulated crash");
            checkEq(events1, List.of("exec:1", "exec:step2", "exec:3:fail", "exec:3:fail", "comp:step2", "comp:1:crash"), "pre-crash trace");

            // 2. Crash mid-forward: stepA completes, stepB crashes with Error
            List<String> events2 = new ArrayList<>();
            List<SagaStep> crashFwdSteps = List.of(
                    recordingStep("A", events2, 0, false),
                    new SagaStep() {
                        @Override public String name() { return "B"; }
                        @Override public void execute(String id) {
                            events2.add("exec:B:crash");
                            throw new SimulatedCrashError("crash during exec B");
                        }
                        @Override public void compensate(String id) { events2.add("comp:B"); }
                    },
                    recordingStep("C", events2, 0, false)
            );
            try {
                o1.executeSaga("crash-fwd", crashFwdSteps);
                throw new AssertionError("expected crash-fwd error");
            } catch (SimulatedCrashError expected) {
                // ok
            }

            // Append corrupt tail bytes to ensure journal recovery tolerates partial writes
            Files.write(log, new byte[]{0, 0, 0, 99, 1, 2, 3}, StandardOpenOption.APPEND);

            // Restart orchestrator and resume both pending sagas!
            List<String> recoveryComp = new ArrayList<>();
            List<String> recoveryFwd = new ArrayList<>();
            SagaOrchestrator o2 = new SagaOrchestrator(log, 1);
            checkEq(o2.getStatus("crash-comp"), SagaStatus.COMPENSATING, "crash-comp recovered as COMPENSATING");
            checkEq(o2.getStatus("crash-fwd"), SagaStatus.RUNNING, "crash-fwd recovered as RUNNING");

            Map<String, SagaStatus> resumed = o2.resumePendingSagas(Map.of(
                    "crash-comp", List.of(
                            recordingStep("step1", recoveryComp, 0, false),
                            recordingStep("step2", recoveryComp, 0, false),
                            recordingStep("step3", recoveryComp, 0, false)
                    ),
                    "crash-fwd", List.of(
                            recordingStep("A", recoveryFwd, 0, false),
                            recordingStep("B", recoveryFwd, 0, false),
                            recordingStep("C", recoveryFwd, 0, false)
                    )
            ));
            checkEq(resumed.get("crash-comp"), SagaStatus.COMPENSATED, "crash-comp finished");
            checkEq(resumed.get("crash-fwd"), SagaStatus.COMPLETED, "crash-fwd finished");
            // Crucial: step2 MUST NOT be re-compensated, step3 MUST NOT be compensated!
            checkEq(recoveryComp, List.of("comp:step1"), "only uncompensated step1 ran");
            // Crucial: stepA MUST NOT be re-executed!
            checkEq(recoveryFwd, List.of("exec:B", "exec:C"), "only uncompleted B and C ran");

            // Calling resumePendingSagas again returns empty map
            checkEq(o2.resumePendingSagas(Map.of("crash-comp", List.of(), "crash-fwd", List.of())).size(), 0, "no more pending sagas");
        } finally {
            Files.deleteIfExists(log);
        }
        System.out.println("PASS: testSagaCrashRecoveryMidForwardAndMidCompensate");
    }

    private static void testSagaConcurrencyAndFailure() throws Exception {
        Path log = Files.createTempFile("saga-conc-", ".log");
        try {
            SagaOrchestrator orch = new SagaOrchestrator(log, 1);
            // Concurrent duplicate submissions of the same sagaId must execute only once!
            AtomicInteger execCount = new AtomicInteger();
            ExecutorService pool = Executors.newFixedThreadPool(8);
            CountDownLatch start = new CountDownLatch(1);
            List<SagaStep> single = List.of(new SagaStep() {
                @Override public String name() { return "only"; }
                @Override public void execute(String id) throws Exception {
                    Thread.sleep(20);
                    execCount.incrementAndGet();
                }
                @Override public void compensate(String id) {}
            });
            List<Future<SagaStatus>> futs = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                futs.add(pool.submit(() -> {
                    start.await();
                    return orch.executeSaga("dup-saga", single);
                }));
            }
            start.countDown();
            for (Future<SagaStatus> f : futs) {
                checkEq(f.get(5, TimeUnit.SECONDS), SagaStatus.COMPLETED, "concurrent dup completed");
            }
            checkEq(execCount.get(), 1, "dup saga executed strictly once");

            // Compensation failure transitions to FAILED
            SagaStatus failed = orch.executeSaga("comp-fail", List.of(
                    new SagaStep() {
                        @Override public String name() { return "ok"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) { throw new RuntimeException("comp boom"); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "boom"; }
                        @Override public void execute(String id) { throw new RuntimeException("exec boom"); }
                        @Override public void compensate(String id) {}
                    }
            ));
            checkEq(failed, SagaStatus.FAILED, "unrecoverable compensation failure");

            pool.shutdown();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        } finally {
            Files.deleteIfExists(log);
        }
        System.out.println("PASS: testSagaConcurrencyAndFailure");
    }

    private static SagaStep recordingStep(String name, List<String> log, int failTimes, boolean failComp) {
        AtomicInteger attempts = new AtomicInteger();
        return new SagaStep() {
            @Override public String name() { return name; }
            @Override public void execute(String id) {
                int n = attempts.incrementAndGet();
                log.add("exec:" + name);
                if (n <= failTimes) {
                    throw new RuntimeException("fail " + name);
                }
            }
            @Override public void compensate(String id) {
                log.add("comp:" + name);
                if (failComp) {
                    throw new RuntimeException("comp fail " + name);
                }
            }
        };
    }
}
