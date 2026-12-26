package exchange;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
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
        private static final long serialVersionUID = 1L;

        SimulatedCrashError(String msg) {
            super(msg);
        }
    }

    public static void main(String[] args) throws Exception {
        testMatchingAndAccounting();
        testOrderTypesAndStp();
        testModifyOrderPriorityAndFunds();
        testMarketSellAndEdgeCases();
        testSlowListenerIsolationSla();
        testSlowListenerIsolationWithWalEnabled();
        testHighThroughputAndConservation();
        testWalDeterministicReplaySingleThreaded();
        testWalDeterministicReplayConcurrent();
        testSagaRetriesReverseCompAndIdempotency();
        testSagaCrashRecoveryMidCompensation();
        testSagaCrashRecoveryMidExecution();
        testSagaCompensationFailureAndRecovery();
        testSagaDoubleCrashAndStep0Failure();
        System.out.println("ALL_COMPREHENSIVE_TESTS_PASSED");
    }

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("FAILED: " + msg);
        }
    }

    private static void testMatchingAndAccounting() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("alice", "USD", 10_000);
            engine.deposit("bob", "BTC", 20);
            engine.deposit("carol", "BTC", 20);

            // Price-time priority on asks: bob @ 100 (first), carol @ 100 (second), bob @ 102
            OrderResult s1 = engine.submitOrder(new OrderRequest("s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 3, StpMode.NONE));
            OrderResult s2 = engine.submitOrder(new OrderRequest("s2", "carol", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 4, StpMode.NONE));
            OrderResult s3 = engine.submitOrder(new OrderRequest("s3", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 102, 5, StpMode.NONE));
            check(s1.status() == OrderStatus.OPEN && s2.status() == OrderStatus.OPEN && s3.status() == OrderStatus.OPEN, "sells open");

            // Verify seller reserved balances
            check(engine.getBalance("bob", "BTC").equals(new BalanceSnapshot(12, 8)), "bob BTC reserved 8");
            check(engine.getBalance("carol", "BTC").equals(new BalanceSnapshot(16, 4)), "carol BTC reserved 4");

            // Check order book snapshot
            OrderBookSnapshot snap = engine.getOrderBook("BTC-USD", 10);
            check(snap.bids().isEmpty(), "no bids yet");
            check(snap.asks().size() == 2, "2 ask levels");
            check(snap.asks().get(0).equals(new BookLevel(100, 7, 2)), "ask level 100 qty 7 count 2");
            check(snap.asks().get(1).equals(new BookLevel(102, 5, 1)), "ask level 102 qty 5 count 1");

            // Price improvement refund: alice buys 10 @ 105 -> fills 3@100 (bob), 4@100 (carol), 3@102 (bob)
            // Initial reserve = 1050; actual cost = 300 + 400 + 306 = 1006; price improvement refund = 44
            OrderResult b1 = engine.submitOrder(new OrderRequest("b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 105, 10, StpMode.NONE));
            check(b1.status() == OrderStatus.FILLED, "b1 filled");
            check(b1.filledQty() == 10 && b1.remainingQty() == 0, "b1 qty");
            check(b1.trades().size() == 3, "b1 3 trades");
            check(b1.trades().get(0).sellOrderId().equals("s1") && b1.trades().get(0).priceTicks() == 100 && b1.trades().get(0).quantity() == 3, "FIFO trade 1");
            check(b1.trades().get(1).sellOrderId().equals("s2") && b1.trades().get(1).priceTicks() == 100 && b1.trades().get(1).quantity() == 4, "FIFO trade 2");
            check(b1.trades().get(2).sellOrderId().equals("s3") && b1.trades().get(2).priceTicks() == 102 && b1.trades().get(2).quantity() == 3, "FIFO trade 3");

            check(engine.getBalance("alice", "USD").equals(new BalanceSnapshot(10_000 - 1006, 0)), "alice USD exact with price improvement refund");
            check(engine.getBalance("alice", "BTC").equals(new BalanceSnapshot(10, 0)), "alice BTC = 10");
            check(engine.getBalance("bob", "USD").equals(new BalanceSnapshot(606, 0)), "bob USD = 606");
            check(engine.getBalance("bob", "BTC").equals(new BalanceSnapshot(12, 2)), "bob BTC remaining reserved 2");
            check(engine.getBalance("carol", "USD").equals(new BalanceSnapshot(400, 0)), "carol USD = 400");
            check(engine.getBalance("carol", "BTC").equals(new BalanceSnapshot(16, 0)), "carol BTC reserved 0");

            // Partial fill + price improvement + resting remainder + cancel unreserve
            // Remaining ask is s3: 2 @ 102. Alice buys 5 @ 110 -> fills 2 @ 102 (cost 204, refund 16), rests 3 @ 110 (reserved 330)
            OrderResult b2 = engine.submitOrder(new OrderRequest("b2", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 110, 5, StpMode.NONE));
            check(b2.status() == OrderStatus.PARTIAL && b2.filledQty() == 2 && b2.remainingQty() == 3, "b2 partial");
            check(engine.getBalance("alice", "USD").equals(new BalanceSnapshot(10_000 - 1006 - 204 - 330, 330)), "alice partial USD reserve & refund");

            // Cancel b2 -> releases 330 to available
            check(engine.cancelOrder("BTC-USD", "b2"), "cancel b2");
            check(!engine.cancelOrder("BTC-USD", "b2"), "second cancel false");
            check(engine.getBalance("alice", "USD").equals(new BalanceSnapshot(10_000 - 1006 - 204, 0)), "alice unreserved after cancel");

            // Insufficient funds reject
            OrderResult badBuy = engine.submitOrder(new OrderRequest("bad1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 10_000, 2, StpMode.NONE));
            check(badBuy.status() == OrderStatus.REJECTED, "insufficient USD rejected");
            OrderResult badSell = engine.submitOrder(new OrderRequest("bad2", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 999, StpMode.NONE));
            check(badSell.status() == OrderStatus.REJECTED, "insufficient BTC rejected");
        }
        System.out.println("PASS: testMatchingAndAccounting");
    }

    private static void testOrderTypesAndStp() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("ETH-USD");
            engine.deposit("maker", "ETH", 100);
            engine.deposit("maker", "USD", 100_000);
            engine.deposit("taker", "ETH", 100);
            engine.deposit("taker", "USD", 100_000);

            // Seed asks: 5 @ 100, 5 @ 105
            engine.submitOrder(new OrderRequest("a1", "maker", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            engine.submitOrder(new OrderRequest("a2", "maker", "ETH-USD", Side.SELL, OrderType.LIMIT, 105, 5, StpMode.NONE));

            // POST_ONLY crossing -> REJECTED without mutating book
            OrderResult poReject = engine.submitOrder(new OrderRequest("po1", "taker", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 100, 2, StpMode.NONE));
            check(poReject.status() == OrderStatus.REJECTED, "POST_ONLY crossing rejected");
            check(engine.getBalance("taker", "USD").reserved() == 0, "POST_ONLY reject leaves zero reserve");

            // POST_ONLY non-crossing -> OPEN
            OrderResult poOpen = engine.submitOrder(new OrderRequest("po2", "taker", "ETH-USD", Side.BUY, OrderType.POST_ONLY, 99, 3, StpMode.NONE));
            check(poOpen.status() == OrderStatus.OPEN, "POST_ONLY non-crossing open");
            check(engine.getBalance("taker", "USD").reserved() == 297, "POST_ONLY reserved 297");

            // FOK insufficient liquidity -> REJECTED, book untouched
            OrderResult fokReject = engine.submitOrder(new OrderRequest("fok1", "taker", "ETH-USD", Side.BUY, OrderType.FOK, 100, 6, StpMode.NONE));
            check(fokReject.status() == OrderStatus.REJECTED, "FOK insufficient rejected");
            check(engine.getOrderBook("ETH-USD", 10).asks().get(0).totalQuantity() == 5, "FOK reject did not touch a1");

            // FOK exact liquidity -> FILLED
            OrderResult fokFill = engine.submitOrder(new OrderRequest("fok2", "taker", "ETH-USD", Side.BUY, OrderType.FOK, 105, 8, StpMode.NONE));
            check(fokFill.status() == OrderStatus.FILLED && fokFill.filledQty() == 8 && fokFill.trades().size() == 2, "FOK filled across 2 levels");
            // Remaining ask should be 2 @ 105
            check(engine.getOrderBook("ETH-USD", 10).asks().get(0).equals(new BookLevel(105, 2, 1)), "2 remaining @ 105");

            // IOC partial fill -> fills 2 @ 105, cancels remaining 4 immediately without resting
            long takerAvailBeforeIoc = engine.getBalance("taker", "USD").available();
            long takerResBeforeIoc = engine.getBalance("taker", "USD").reserved();
            OrderResult iocPartial = engine.submitOrder(new OrderRequest("ioc1", "taker", "ETH-USD", Side.BUY, OrderType.IOC, 110, 6, StpMode.NONE));
            check(iocPartial.status() == OrderStatus.PARTIAL && iocPartial.filledQty() == 2 && iocPartial.remainingQty() == 4, "IOC partial");
            check(engine.getOrderBook("ETH-USD", 10).asks().isEmpty(), "asks emptied by IOC");
            check(engine.getOrderBook("ETH-USD", 10).bids().size() == 1 && engine.getOrderBook("ETH-USD", 10).bids().get(0).priceTicks() == 99, "IOC did not rest");
            check(engine.getBalance("taker", "USD").reserved() == takerResBeforeIoc, "IOC unfilled immediately unreserved");
            check(engine.getBalance("taker", "USD").available() == takerAvailBeforeIoc - 210, "IOC exact cost with price improvement");

            // IOC zero fill -> CANCELED
            OrderResult iocZero = engine.submitOrder(new OrderRequest("ioc2", "taker", "ETH-USD", Side.BUY, OrderType.IOC, 100, 3, StpMode.NONE));
            check(iocZero.status() == OrderStatus.CANCELED && iocZero.filledQty() == 0, "IOC zero fill canceled");
            check(engine.getBalance("taker", "USD").reserved() == takerResBeforeIoc, "IOC zero fill unreserved");

            // MARKET BUY tests: insufficient funds rejected atomically, sufficient funds sweeps, empty cancels
            engine.deposit("poor", "USD", 250);
            engine.submitOrder(new OrderRequest("m_ask1", "maker", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 2, StpMode.NONE));
            engine.submitOrder(new OrderRequest("m_ask2", "maker", "ETH-USD", Side.SELL, OrderType.LIMIT, 120, 2, StpMode.NONE));
            // Needs 2*100 + 1*120 = 320 > 250 -> REJECTED, book untouched
            OrderResult mktReject = engine.submitOrder(new OrderRequest("mkt1", "poor", "ETH-USD", Side.BUY, OrderType.MARKET, 0, 3, StpMode.NONE));
            check(mktReject.status() == OrderStatus.REJECTED, "MARKET BUY insufficient rejected");
            check(engine.getOrderBook("ETH-USD", 10).asks().size() == 2, "MARKET BUY reject untouched book");
            check(engine.getBalance("poor", "USD").equals(new BalanceSnapshot(250, 0)), "poor USD unchanged");

            // MARKET BUY for qty 2 (cost 200 <= 250) -> FILLED
            OrderResult mktFill = engine.submitOrder(new OrderRequest("mkt2", "poor", "ETH-USD", Side.BUY, OrderType.MARKET, 0, 2, StpMode.NONE));
            check(mktFill.status() == OrderStatus.FILLED && mktFill.filledQty() == 2, "MARKET BUY filled");
            check(engine.getBalance("poor", "USD").equals(new BalanceSnapshot(50, 0)), "poor USD spent 200");
            check(engine.getBalance("poor", "ETH").equals(new BalanceSnapshot(2, 0)), "poor ETH = 2");

            // MARKET BUY exceeding book depth (qty 5 vs 2 @ 120 available, cost 240) -> PARTIAL, never rests
            OrderResult mktPartial = engine.submitOrder(new OrderRequest("mkt3", "taker", "ETH-USD", Side.BUY, OrderType.MARKET, 0, 5, StpMode.NONE));
            check(mktPartial.status() == OrderStatus.PARTIAL && mktPartial.filledQty() == 2 && mktPartial.remainingQty() == 3, "MARKET BUY partial");
            check(engine.getOrderBook("ETH-USD", 10).asks().isEmpty(), "asks empty");

            // MARKET BUY on empty book -> CANCELED
            OrderResult mktEmpty = engine.submitOrder(new OrderRequest("mkt4", "taker", "ETH-USD", Side.BUY, OrderType.MARKET, 0, 2, StpMode.NONE));
            check(mktEmpty.status() == OrderStatus.CANCELED && mktEmpty.filledQty() == 0, "MARKET BUY empty canceled");

            // STP tests: CANCEL_NEWEST, CANCEL_OLDEST, FOK + STP, NONE
            engine.submitOrder(new OrderRequest("stp_a1", "maker", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 3, StpMode.NONE));
            engine.submitOrder(new OrderRequest("stp_a2", "taker", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 4, StpMode.NONE));
            engine.submitOrder(new OrderRequest("stp_a3", "maker", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));

            // FOK with CANCEL_NEWEST by taker for qty 5: sees maker(3), then taker(4) -> CANCEL_NEWEST stops at 3 < 5 -> REJECTED!
            OrderResult fokStpCn = engine.submitOrder(new OrderRequest("fok_cn", "taker", "ETH-USD", Side.BUY, OrderType.FOK, 100, 5, StpMode.CANCEL_NEWEST));
            check(fokStpCn.status() == OrderStatus.REJECTED, "FOK+CANCEL_NEWEST rejected");
            check(engine.getOrderBook("ETH-USD", 10).asks().get(0).equals(new BookLevel(100, 12, 3)), "FOK+CANCEL_NEWEST book untouched");

            // FOK with CANCEL_OLDEST by taker for qty 9: excludes taker(4), maker has 3+5=8 < 9 -> REJECTED, stp_a2 MUST NOT be canceled!
            OrderResult fokStpCoReject = engine.submitOrder(new OrderRequest("fok_co_r", "taker", "ETH-USD", Side.BUY, OrderType.FOK, 100, 9, StpMode.CANCEL_OLDEST));
            check(fokStpCoReject.status() == OrderStatus.REJECTED, "FOK+CANCEL_OLDEST insufficient rejected");
            check(engine.getOrderBook("ETH-USD", 10).asks().get(0).equals(new BookLevel(100, 12, 3)), "FOK+CANCEL_OLDEST reject must NOT cancel own order");

            // LIMIT with CANCEL_NEWEST by taker for qty 6: fills 3 against stp_a1, hits own stp_a2 -> stops & cancels remainder 3; stp_a2 remains!
            long takerResBeforeStp = engine.getBalance("taker", "USD").reserved();
            OrderResult cnRes = engine.submitOrder(new OrderRequest("cn1", "taker", "ETH-USD", Side.BUY, OrderType.LIMIT, 100, 6, StpMode.CANCEL_NEWEST));
            check(cnRes.status() == OrderStatus.PARTIAL && cnRes.filledQty() == 3 && cnRes.remainingQty() == 3, "CANCEL_NEWEST partial");
            check(engine.getBalance("taker", "USD").reserved() == takerResBeforeStp, "CANCEL_NEWEST remainder unreserved");
            check(engine.getOrderBook("ETH-USD", 10).asks().get(0).equals(new BookLevel(100, 9, 2)), "stp_a2 and stp_a3 still on book");

            // LIMIT with CANCEL_OLDEST by taker for qty 7: cancels own stp_a2 (unreserves 4 ETH), fills 5 against stp_a3, rests 2 @ 100!
            long takerEthResBefore = engine.getBalance("taker", "ETH").reserved();
            check(takerEthResBefore == 4, "taker had 4 ETH reserved for stp_a2");
            OrderResult coRes = engine.submitOrder(new OrderRequest("co1", "taker", "ETH-USD", Side.BUY, OrderType.LIMIT, 100, 7, StpMode.CANCEL_OLDEST));
            check(coRes.status() == OrderStatus.PARTIAL && coRes.filledQty() == 5 && coRes.remainingQty() == 2, "CANCEL_OLDEST partial + rest");
            check(engine.getBalance("taker", "ETH").reserved() == 0, "stp_a2 ETH unreserved");
            check(engine.getOrderBook("ETH-USD", 10).asks().isEmpty(), "asks cleared");
            check(engine.getOrderBook("ETH-USD", 10).bids().get(0).equals(new BookLevel(100, 2, 1)), "co1 remainder rested at 100");

            // STP NONE self-match conservation check
            long takerUsdTotalBefore = engine.getBalance("taker", "USD").available() + engine.getBalance("taker", "USD").reserved();
            long takerEthTotalBefore = engine.getBalance("taker", "ETH").available() + engine.getBalance("taker", "ETH").reserved();
            OrderResult selfMatch = engine.submitOrder(new OrderRequest("self1", "taker", "ETH-USD", Side.SELL, OrderType.LIMIT, 100, 2, StpMode.NONE));
            check(selfMatch.status() == OrderStatus.FILLED && selfMatch.trades().size() == 1, "STP NONE self match filled");
            long takerUsdTotalAfter = engine.getBalance("taker", "USD").available() + engine.getBalance("taker", "USD").reserved();
            long takerEthTotalAfter = engine.getBalance("taker", "ETH").available() + engine.getBalance("taker", "ETH").reserved();
            check(takerUsdTotalBefore == takerUsdTotalAfter && takerEthTotalBefore == takerEthTotalAfter, "STP NONE exact conservation");
        }
        System.out.println("PASS: testOrderTypesAndStp");
    }

    private static void testModifyOrderPriorityAndFunds() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("SOL-USD");
            engine.deposit("u1", "USD", 1000);
            engine.deposit("u2", "USD", 1000);
            engine.deposit("u3", "USD", 1000);
            engine.deposit("seller", "SOL", 100);

            // Queue 3 bids at price 100: b1 (qty 5), b2 (qty 5), b3 (qty 5)
            engine.submitOrder(new OrderRequest("b1", "u1", "SOL-USD", Side.BUY, OrderType.LIMIT, 100, 5, StpMode.NONE));
            engine.submitOrder(new OrderRequest("b2", "u2", "SOL-USD", Side.BUY, OrderType.LIMIT, 100, 5, StpMode.NONE));
            engine.submitOrder(new OrderRequest("b3", "u3", "SOL-USD", Side.BUY, OrderType.LIMIT, 100, 5, StpMode.NONE));

            // 1. Reduce b1 qty from 5 -> 3 at same price 100: MUST preserve FIFO priority ahead of b2 & release 200 USD!
            OrderResult modReduce = engine.modifyOrder("SOL-USD", "b1", 100, 3);
            check(modReduce.status() == OrderStatus.OPEN && modReduce.remainingQty() == 3, "modify reduce open");
            check(engine.getBalance("u1", "USD").equals(new BalanceSnapshot(700, 300)), "u1 excess reserve released");

            // 2. Increase b2 qty from 5 -> 6 at same price 100: MUST lose priority and move BEHIND b3!
            OrderResult modInc = engine.modifyOrder("SOL-USD", "b2", 100, 6);
            check(modInc.status() == OrderStatus.OPEN && modInc.remainingQty() == 6, "modify increase open");
            check(engine.getBalance("u2", "USD").equals(new BalanceSnapshot(400, 600)), "u2 extra reserve locked");

            // 3. Reject modify with insufficient balance -> original order b3 stays INTACT ahead of b2!
            OrderResult modBad = engine.modifyOrder("SOL-USD", "b3", 100, 15); // needs 1500 > 1000
            check(modBad.status() == OrderStatus.REJECTED, "modify insufficient balance rejected");
            check(engine.getBalance("u3", "USD").equals(new BalanceSnapshot(500, 500)), "u3 balance untouched");

            // Verify FIFO order is now: b1(3), b3(5), b2(6) by selling 9 @ 100!
            OrderResult sweep = engine.submitOrder(new OrderRequest("s1", "seller", "SOL-USD", Side.SELL, OrderType.LIMIT, 100, 9, StpMode.NONE));
            check(sweep.status() == OrderStatus.FILLED && sweep.trades().size() == 3, "sweep 3 makers");
            check(sweep.trades().get(0).buyOrderId().equals("b1") && sweep.trades().get(0).quantity() == 3, "b1 preserved first FIFO");
            check(sweep.trades().get(1).buyOrderId().equals("b3") && sweep.trades().get(1).quantity() == 5, "b3 stayed ahead of b2");
            check(sweep.trades().get(2).buyOrderId().equals("b2") && sweep.trades().get(2).quantity() == 1, "b2 moved to tail");

            // 4. Modify price upward to cross resting ask with price improvement refund
            engine.submitOrder(new OrderRequest("ask1", "seller", "SOL-USD", Side.SELL, OrderType.LIMIT, 105, 3, StpMode.NONE));
            // b2 currently has 5 remaining @ 100 (reserved 500, u2 avail 400). Modify to 4 @ 110 (needs 440 -> delta -60!)
            OrderResult modCross = engine.modifyOrder("SOL-USD", "b2", 110, 4);
            check(modCross.status() == OrderStatus.PARTIAL && modCross.filledQty() == 3 && modCross.remainingQty() == 1, "modify price crossed ask");
            check(modCross.trades().size() == 1 && modCross.trades().get(0).priceTicks() == 105, "modify executed at maker price 105");
            // u2 spent 1*100 (earlier) + 3*105 (now) = 415; resting 1 @ 110 reserves 110; avail = 1000 - 415 - 110 = 475
            check(engine.getBalance("u2", "USD").equals(new BalanceSnapshot(475, 110)), "u2 exact balance after crossing modify");

            // Non-existent order
            check(engine.modifyOrder("SOL-USD", "missing", 100, 1).status() == OrderStatus.REJECTED, "missing order modify rejected");
        }
        System.out.println("PASS: testModifyOrderPriorityAndFunds");
    }

    private static void testSlowListenerIsolationSla() throws Exception {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("SLOW-USD");
            String[] fastSymbols = {"FAST1-USD", "FAST2-USD", "FAST3-USD", "FAST4-USD"};
            for (String s : fastSymbols) {
                engine.registerSymbol(s);
            }

            // Shared accounts across SLOW-USD and FAST1..FAST4!
            String[] users = {"shared_buyer", "shared_seller", "fast_u1", "fast_u2"};
            long depositUsd = 100_000_000L;
            long depositBase = 1_000_000L;
            for (String u : users) {
                engine.deposit(u, "USD", depositUsd);
                engine.deposit(u, "SLOW", depositBase);
                for (String s : fastSymbols) {
                    engine.deposit(u, s.split("-")[0], depositBase);
                }
            }

            CountDownLatch slowListenerEntered = new CountDownLatch(1);
            AtomicBoolean stopSlow = new AtomicBoolean(false);
            AtomicInteger slowTrades = new AtomicInteger(0);

            engine.setTradeListener("SLOW-USD", trade -> {
                slowListenerEntered.countDown();
                slowTrades.incrementAndGet();
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });

            ExecutorService slowExec = Executors.newFixedThreadPool(3);
            List<Future<?>> slowFutures = new ArrayList<>();
            AtomicLong slowSeq = new AtomicLong(0);
            for (int t = 0; t < 3; t++) {
                slowFutures.add(slowExec.submit(() -> {
                    while (!stopSlow.get()) {
                        long id = slowSeq.incrementAndGet();
                        engine.submitOrder(new OrderRequest("ss-" + id, "shared_seller", "SLOW-USD", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
                        engine.submitOrder(new OrderRequest("sb-" + id, "shared_buyer", "SLOW-USD", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                    }
                }));
            }

            check(slowListenerEntered.await(5, TimeUnit.SECONDS), "SLOW-USD listener entered");

            // Check getBalance is NOT blocked while SLOW-USD listener sleeps 50ms
            long balStartNs = System.nanoTime();
            BalanceSnapshot bs = engine.getBalance("shared_buyer", "USD");
            long balMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - balStartNs);
            check(bs.available() >= 0 && balMs < 25, "getBalance unblocked during slow listener: " + balMs + "ms");

            // Submit 800 orders across FAST1..FAST4 using shared accounts while SLOW-USD is hammered!
            ExecutorService fastExec = Executors.newFixedThreadPool(4);
            CountDownLatch fastStart = new CountDownLatch(1);
            List<Future<?>> fastFutures = new ArrayList<>();
            long t0 = System.nanoTime();
            for (int i = 0; i < 4; i++) {
                final String sym = fastSymbols[i];
                final int tid = i;
                fastFutures.add(fastExec.submit(() -> {
                    try {
                        fastStart.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    for (int k = 0; k < 100; k++) {
                        // 200 orders per symbol = 800 total (100 sell + 100 buy, mixing shared users!)
                        String seller = (k % 2 == 0) ? "shared_seller" : "fast_u1";
                        String buyer = (k % 2 == 0) ? "shared_buyer" : "fast_u2";
                        engine.submitOrder(new OrderRequest("fs-" + tid + "-" + k, seller, sym, Side.SELL, OrderType.LIMIT, 100 + (k % 5), 2, StpMode.NONE));
                        engine.submitOrder(new OrderRequest("fb-" + tid + "-" + k, buyer, sym, Side.BUY, OrderType.IOC, 105, 2, StpMode.NONE));
                    }
                }));
            }
            fastStart.countDown();
            for (Future<?> f : fastFutures) {
                f.get(5, TimeUnit.SECONDS);
            }
            long fastElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

            stopSlow.set(true);
            for (Future<?> f : slowFutures) {
                f.get(10, TimeUnit.SECONDS);
            }
            fastExec.shutdown();
            slowExec.shutdown();

            System.out.println("METRIC: slow_listener_isolation_800_fast_orders_ms=" + fastElapsedMs
                    + " (slow_trades_processed=" + slowTrades.get() + ")");
            check(fastElapsedMs < 300, "Fast symbols blocked by SLOW-USD! elapsed=" + fastElapsedMs + "ms");
            check(slowTrades.get() >= 1, "SLOW-USD actually processed trades");

            // Verify conservation across all shared accounts & assets
            long totalUsd = 0;
            for (String u : users) {
                BalanceSnapshot b = engine.getBalance(u, "USD");
                check(b.available() >= 0 && b.reserved() >= 0, "non-negative USD");
                totalUsd += b.available() + b.reserved();
            }
            check(totalUsd == users.length * depositUsd, "USD conservation after slow-listener stress");
        }
        System.out.println("PASS: testSlowListenerIsolationSla");
    }

    private static void testHighThroughputAndConservation() throws Exception {
        final int numSymbols = 8;
        final int ordersPerThread = 3200; // 8 * 3200 = 25,600 mixed orders
        final int numUsers = 16;
        final long initUsd = 100_000_000L;
        final long initBase = 1_000_000L;

        try (MatchingEngine engine = new MatchingEngine()) {
            String[] symbols = new String[numSymbols];
            String[] bases = new String[numSymbols];
            for (int i = 0; i < numSymbols; i++) {
                bases[i] = "SYM" + i;
                symbols[i] = bases[i] + "-USD";
                engine.registerSymbol(symbols[i]);
            }
            String[] users = new String[numUsers];
            for (int u = 0; u < numUsers; u++) {
                users[u] = "user_" + u;
                engine.deposit(users[u], "USD", initUsd);
                for (String base : bases) {
                    engine.deposit(users[u], base, initBase);
                }
            }

            ExecutorService pool = Executors.newFixedThreadPool(numSymbols);
            CountDownLatch ready = new CountDownLatch(numSymbols);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<Long>> futures = new ArrayList<>();
            ConcurrentHashMap<String, List<String>> openIdsPerSym = new ConcurrentHashMap<>();

            for (int s = 0; s < numSymbols; s++) {
                final String sym = symbols[s];
                final int symIdx = s;
                futures.add(pool.submit(() -> {
                    Random rng = new Random(1000L + symIdx);
                    List<String> recentResting = new ArrayList<>(512);
                    ready.countDown();
                    go.await();
                    long ops = 0;
                    for (int i = 0; i < ordersPerThread; i++) {
                        int action = rng.nextInt(10);
                        if (action == 0 && !recentResting.isEmpty()) {
                            String cid = recentResting.remove(recentResting.size() - 1);
                            engine.cancelOrder(sym, cid);
                            ops++;
                        } else if (action == 1 && !recentResting.isEmpty()) {
                            String mid = recentResting.get(recentResting.size() - 1);
                            long newPrice = 95 + rng.nextInt(11);
                            long newQty = 1 + rng.nextInt(10);
                            OrderResult mr = engine.modifyOrder(sym, mid, newPrice, newQty);
                            if (mr.status() == OrderStatus.FILLED || mr.status() == OrderStatus.CANCELED) {
                                recentResting.remove(recentResting.size() - 1);
                            }
                            ops++;
                        } else {
                            String uid = users[rng.nextInt(numUsers)];
                            Side side = rng.nextBoolean() ? Side.BUY : Side.SELL;
                            OrderType type = (action < 7) ? OrderType.LIMIT : OrderType.IOC;
                            long price = 95 + rng.nextInt(11);
                            long qty = 1 + rng.nextInt(10);
                            StpMode stp = (i % 7 == 0) ? StpMode.CANCEL_OLDEST
                                    : (i % 5 == 0 ? StpMode.CANCEL_NEWEST : StpMode.NONE);
                            String oid = "o-" + symIdx + "-" + i;
                            OrderResult res = engine.submitOrder(new OrderRequest(oid, uid, sym, side, type, price, qty, stp));
                            if (type == OrderType.LIMIT && (res.status() == OrderStatus.OPEN || res.status() == OrderStatus.PARTIAL)) {
                                recentResting.add(oid);
                            }
                            ops++;
                        }
                    }
                    openIdsPerSym.put(sym, recentResting);
                    return ops;
                }));
            }

            ready.await(5, TimeUnit.SECONDS);
            long t0 = System.nanoTime();
            go.countDown();
            long totalOps = 0;
            for (Future<Long> f : futures) {
                totalOps += f.get(30, TimeUnit.SECONDS);
            }
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            pool.shutdown();

            System.out.println("METRIC: throughput_ops=" + totalOps + " elapsed_ms=" + elapsedMs
                    + " ops_per_sec=" + (elapsedMs > 0 ? (totalOps * 1000 / elapsedMs) : totalOps * 1000));
            check(totalOps >= 24_000, "at least 24k ops executed");
            check(elapsedMs < 2000, "throughput SLA exceeded: " + elapsedMs + "ms");

            // Strict asset conservation across all users & all assets
            long totalUsd = 0;
            long totalUsdReserved = 0;
            for (String u : users) {
                BalanceSnapshot b = engine.getBalance(u, "USD");
                check(b.available() >= 0 && b.reserved() >= 0, "negative USD balance for " + u);
                totalUsd += b.available() + b.reserved();
                totalUsdReserved += b.reserved();
            }
            check(totalUsd == numUsers * initUsd, "USD conservation violated: " + totalUsd);

            long bookBidReservedUsd = 0;
            for (int s = 0; s < numSymbols; s++) {
                long totalBase = 0;
                long totalBaseReserved = 0;
                for (String u : users) {
                    BalanceSnapshot b = engine.getBalance(u, bases[s]);
                    check(b.available() >= 0 && b.reserved() >= 0, "negative base balance");
                    totalBase += b.available() + b.reserved();
                    totalBaseReserved += b.reserved();
                }
                check(totalBase == numUsers * initBase, "base conservation violated for " + bases[s]);

                OrderBookSnapshot snap = engine.getOrderBook(symbols[s], 10_000);
                // Verify no crossed book
                if (!snap.bids().isEmpty() && !snap.asks().isEmpty()) {
                    check(snap.bids().get(0).priceTicks() < snap.asks().get(0).priceTicks(),
                            "crossed book detected on " + symbols[s]);
                }
                long askBookQty = 0;
                for (BookLevel lvl : snap.asks()) {
                    check(lvl.totalQuantity() > 0 && lvl.orderCount() > 0, "ghost ask level");
                    askBookQty += lvl.totalQuantity();
                }
                check(askBookQty == totalBaseReserved, "ask book qty != reserved base on " + symbols[s]);

                for (BookLevel lvl : snap.bids()) {
                    check(lvl.totalQuantity() > 0 && lvl.orderCount() > 0, "ghost bid level");
                    bookBidReservedUsd += lvl.priceTicks() * lvl.totalQuantity();
                }
            }
            check(bookBidReservedUsd == totalUsdReserved, "bid book reserved USD != sum of user USD reserved");
        }
        System.out.println("PASS: testHighThroughputAndConservation");
    }

    private static void testWalDeterministicReplaySingleThreaded() throws Exception {
        Path tmpDir = Files.createTempDirectory("wal-single-");
        Path walPath = tmpDir.resolve("engine.wal");
        try {
            String[] users = {"alice", "bob", "carol"};
            String[] symbols = {"BTC-USD", "ETH-USD"};
            String[] assets = {"USD", "BTC", "ETH"};

            String digestBefore;
            Map<String, BalanceSnapshot> balancesBefore = new HashMap<>();
            Map<String, OrderBookSnapshot> booksBefore = new HashMap<>();

            try (MatchingEngine engine = new MatchingEngine(walPath)) {
                for (String sym : symbols) {
                    engine.registerSymbol(sym);
                }
                for (String u : users) {
                    engine.deposit(u, "USD", 50_000);
                    engine.deposit(u, "BTC", 100);
                    engine.deposit(u, "ETH", 100);
                }

                // Exercise all commands: LIMIT, POST_ONLY, FOK (reject+accept), IOC, MARKET, STP, CANCEL, MODIFY (reduce+reprice)
                engine.submitOrder(new OrderRequest("o1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 10, StpMode.NONE));
                engine.submitOrder(new OrderRequest("o2", "carol", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 8, StpMode.NONE));
                engine.submitOrder(new OrderRequest("o3", "bob", "BTC-USD", Side.SELL, OrderType.POST_ONLY, 105, 5, StpMode.NONE));
                engine.submitOrder(new OrderRequest("o4", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 102, 12, StpMode.NONE)); // price improvement + FIFO
                engine.submitOrder(new OrderRequest("o5", "alice", "BTC-USD", Side.BUY, OrderType.FOK, 105, 100, StpMode.NONE)); // rejected
                engine.submitOrder(new OrderRequest("o6", "alice", "BTC-USD", Side.BUY, OrderType.IOC, 106, 8, StpMode.NONE)); // partial
                engine.submitOrder(new OrderRequest("o7", "carol", "BTC-USD", Side.BUY, OrderType.LIMIT, 95, 10, StpMode.NONE));
                engine.modifyOrder("BTC-USD", "o7", 95, 6); // in-place reduce
                engine.submitOrder(new OrderRequest("o8", "bob", "BTC-USD", Side.BUY, OrderType.LIMIT, 95, 4, StpMode.NONE));
                engine.modifyOrder("BTC-USD", "o7", 96, 7); // price change + increase
                engine.cancelOrder("BTC-USD", "o8");

                engine.submitOrder(new OrderRequest("e1", "alice", "ETH-USD", Side.SELL, OrderType.LIMIT, 200, 5, StpMode.NONE));
                engine.submitOrder(new OrderRequest("e2", "bob", "ETH-USD", Side.SELL, OrderType.LIMIT, 200, 5, StpMode.NONE));
                engine.submitOrder(new OrderRequest("e3", "alice", "ETH-USD", Side.BUY, OrderType.LIMIT, 200, 7, StpMode.CANCEL_OLDEST));
                engine.submitOrder(new OrderRequest("e4", "carol", "ETH-USD", Side.BUY, OrderType.MARKET, 0, 2, StpMode.NONE));

                digestBefore = engine.getStateDigest();
                for (String u : users) {
                    for (String a : assets) {
                        balancesBefore.put(u + ":" + a, engine.getBalance(u, a));
                    }
                }
                for (String sym : symbols) {
                    booksBefore.put(sym, engine.getOrderBook(sym, 100));
                }
            }

            // Simulate a torn trailing line from sudden power loss
            Files.writeString(walPath, "deadbeef\tORD\tpartial_corrupt_line", StandardCharsets.UTF_8, StandardOpenOption.APPEND);

            try (MatchingEngine replayed = new MatchingEngine(walPath)) {
                String digestAfter = replayed.getStateDigest();
                check(digestBefore.equals(digestAfter), "WAL replay digest mismatch: " + digestBefore + " vs " + digestAfter);
                for (String u : users) {
                    for (String a : assets) {
                        BalanceSnapshot before = balancesBefore.get(u + ":" + a);
                        BalanceSnapshot after = replayed.getBalance(u, a);
                        check(before.equals(after), "balance mismatch for " + u + ":" + a + " before=" + before + " after=" + after);
                    }
                }
                for (String sym : symbols) {
                    OrderBookSnapshot before = booksBefore.get(sym);
                    OrderBookSnapshot after = replayed.getOrderBook(sym, 100);
                    check(before.equals(after), "book mismatch for " + sym + " before=" + before + " after=" + after);
                }
            }
        } finally {
            Files.deleteIfExists(walPath);
            Files.deleteIfExists(tmpDir);
        }
        System.out.println("PASS: testWalDeterministicReplaySingleThreaded");
    }

    private static void testWalDeterministicReplayConcurrent() throws Exception {
        Path tmpDir = Files.createTempDirectory("wal-concurrent-");
        Path walPath = tmpDir.resolve("concurrent.wal");
        try {
            String[] symbols = {"A-USD", "B-USD", "C-USD", "D-USD"};
            String[] users = {"u0", "u1", "u2", "u3", "u4", "u5"};
            String digestBefore;
            Map<String, BalanceSnapshot> balancesBefore = new HashMap<>();
            Map<String, OrderBookSnapshot> booksBefore = new HashMap<>();

            try (MatchingEngine engine = new MatchingEngine(walPath)) {
                for (String s : symbols) {
                    engine.registerSymbol(s);
                }
                for (String u : users) {
                    engine.deposit(u, "USD", 50_000_000L);
                    for (String s : symbols) {
                        engine.deposit(u, s.split("-")[0], 500_000L);
                    }
                }

                ExecutorService pool = Executors.newFixedThreadPool(4);
                List<Future<?>> futures = new ArrayList<>();
                for (int s = 0; s < symbols.length; s++) {
                    final String sym = symbols[s];
                    final int idx = s;
                    futures.add(pool.submit(() -> {
                        Random rng = new Random(42L + idx);
                        List<String> resting = new ArrayList<>();
                        for (int i = 0; i < 1000; i++) {
                            int op = rng.nextInt(10);
                            if (op == 0 && !resting.isEmpty()) {
                                engine.cancelOrder(sym, resting.remove(resting.size() - 1));
                            } else if (op == 1 && !resting.isEmpty()) {
                                String oid = resting.get(resting.size() - 1);
                                OrderResult mr = engine.modifyOrder(sym, oid, 98 + rng.nextInt(5), 1 + rng.nextInt(5));
                                if (mr.status() == OrderStatus.FILLED || mr.status() == OrderStatus.CANCELED) {
                                    resting.remove(resting.size() - 1);
                                }
                            } else {
                                String oid = "cw-" + idx + "-" + i;
                                String uid = users[rng.nextInt(users.length)];
                                Side side = rng.nextBoolean() ? Side.BUY : Side.SELL;
                                OrderType type = (op < 7) ? OrderType.LIMIT : OrderType.IOC;
                                OrderResult r = engine.submitOrder(new OrderRequest(
                                        oid, uid, sym, side, type, 98 + rng.nextInt(5), 1 + rng.nextInt(5), StpMode.NONE));
                                if (type == OrderType.LIMIT && (r.status() == OrderStatus.OPEN || r.status() == OrderStatus.PARTIAL)) {
                                    resting.add(oid);
                                }
                            }
                        }
                    }));
                }
                for (Future<?> f : futures) {
                    f.get(20, TimeUnit.SECONDS);
                }
                pool.shutdown();

                digestBefore = engine.getStateDigest();
                for (String u : users) {
                    balancesBefore.put(u + ":USD", engine.getBalance(u, "USD"));
                    for (String s : symbols) {
                        String base = s.split("-")[0];
                        balancesBefore.put(u + ":" + base, engine.getBalance(u, base));
                    }
                }
                for (String s : symbols) {
                    booksBefore.put(s, engine.getOrderBook(s, 500));
                }
            }

            try (MatchingEngine replayed = new MatchingEngine(walPath)) {
                check(digestBefore.equals(replayed.getStateDigest()), "concurrent WAL replay digest mismatch");
                for (String u : users) {
                    check(balancesBefore.get(u + ":USD").equals(replayed.getBalance(u, "USD")), "concurrent WAL USD mismatch");
                    for (String s : symbols) {
                        String base = s.split("-")[0];
                        check(balancesBefore.get(u + ":" + base).equals(replayed.getBalance(u, base)), "concurrent WAL base mismatch");
                    }
                }
                for (String s : symbols) {
                    check(booksBefore.get(s).equals(replayed.getOrderBook(s, 500)), "concurrent WAL book mismatch for " + s);
                }
            }
        } finally {
            Files.deleteIfExists(walPath);
            Files.deleteIfExists(tmpDir);
        }
        System.out.println("PASS: testWalDeterministicReplayConcurrent");
    }

    private static void testSagaRetriesReverseCompAndIdempotency() throws Exception {
        Path tmpDir = Files.createTempDirectory("saga-basic-");
        Path logPath = tmpDir.resolve("saga.log");
        try {
            SagaOrchestrator orch = new SagaOrchestrator(logPath, 2);

            // 1. Retry succeeds on 3rd attempt (1 + 2 retries)
            AtomicInteger s1Attempts = new AtomicInteger(0);
            AtomicInteger s2Attempts = new AtomicInteger(0);
            List<SagaStep> retrySteps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "step1"; }
                        @Override public void execute(String id) throws Exception {
                            if (s1Attempts.incrementAndGet() < 3) {
                                throw new RuntimeException("transient");
                            }
                        }
                        @Override public void compensate(String id) {}
                    },
                    new SagaStep() {
                        @Override public String name() { return "step2"; }
                        @Override public void execute(String id) { s2Attempts.incrementAndGet(); }
                        @Override public void compensate(String id) {}
                    }
            );
            check(orch.executeSaga("saga-ok", retrySteps) == SagaStatus.COMPLETED, "retry succeeded -> COMPLETED");
            check(s1Attempts.get() == 3 && s2Attempts.get() == 1, "exact attempt counts");

            // Idempotent repeat call on same & fresh orchestrator
            check(orch.executeSaga("saga-ok", retrySteps) == SagaStatus.COMPLETED, "idempotent same orch");
            check(s1Attempts.get() == 3 && s2Attempts.get() == 1, "no re-execution on idempotent call");

            // 2. Exhaust retries on step3 -> strict reverse compensation [step2, step1], never compensate step3
            List<String> compOrder = Collections.synchronizedList(new ArrayList<>());
            AtomicInteger s3Attempts = new AtomicInteger(0);
            List<SagaStep> failSteps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "step1"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) { compOrder.add("step1"); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step2"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) { compOrder.add("step2"); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step3"; }
                        @Override public void execute(String id) throws Exception {
                            s3Attempts.incrementAndGet();
                            throw new RuntimeException("permanent");
                        }
                        @Override public void compensate(String id) { compOrder.add("step3_BAD"); }
                    }
            );
            check(orch.executeSaga("saga-rb", failSteps) == SagaStatus.COMPENSATED, "rollback -> COMPENSATED");
            check(s3Attempts.get() == 3, "step3 attempted 1 + 2 retries");
            check(compOrder.equals(List.of("step2", "step1")), "strict reverse compensation order: " + compOrder);

            // Idempotency across restart
            SagaOrchestrator orch2 = new SagaOrchestrator(logPath, 2);
            check(orch2.getStatus("saga-ok") == SagaStatus.COMPLETED, "reloaded COMPLETED");
            check(orch2.getStatus("saga-rb") == SagaStatus.COMPENSATED, "reloaded COMPENSATED");
            check(orch2.executeSaga("saga-ok", retrySteps) == SagaStatus.COMPLETED, "idempotent across restart ok");
            check(orch2.executeSaga("saga-rb", failSteps) == SagaStatus.COMPENSATED, "idempotent across restart rb");
            check(s1Attempts.get() == 3 && compOrder.size() == 2, "zero duplicate executions/compensations across restart");
        } finally {
            Files.deleteIfExists(logPath);
            Files.deleteIfExists(tmpDir);
        }
        System.out.println("PASS: testSagaRetriesReverseCompAndIdempotency");
    }

    private static void testSagaCrashRecoveryMidCompensation() throws Exception {
        Path tmpDir = Files.createTempDirectory("saga-crash-comp-");
        Path logPath = tmpDir.resolve("saga.log");
        try {
            AtomicInteger comp1Count = new AtomicInteger(0);
            AtomicInteger comp2Count = new AtomicInteger(0);
            AtomicInteger comp3Count = new AtomicInteger(0);
            AtomicBoolean crashOnComp1 = new AtomicBoolean(true);

            List<SagaStep> steps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "step1"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) {
                            if (crashOnComp1.getAndSet(false)) {
                                throw new SimulatedCrashError("crash mid-compensation before step1 completes");
                            }
                            comp1Count.incrementAndGet();
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step2"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) { comp2Count.incrementAndGet(); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step3"; }
                        @Override public void execute(String id) throws Exception {
                            throw new RuntimeException("step3 fails");
                        }
                        @Override public void compensate(String id) { comp3Count.incrementAndGet(); }
                    }
            );

            SagaOrchestrator orch1 = new SagaOrchestrator(logPath, 1);
            // Also run an already-completed saga to ensure resumePendingSagas ignores terminal sagas
            AtomicInteger doneRuns = new AtomicInteger(0);
            List<SagaStep> doneSteps = List.of(new SagaStep() {
                @Override public String name() { return "done"; }
                @Override public void execute(String id) { doneRuns.incrementAndGet(); }
                @Override public void compensate(String id) { doneRuns.incrementAndGet(); }
            });
            check(orch1.executeSaga("saga-done", doneSteps) == SagaStatus.COMPLETED, "saga-done completed");

            boolean crashed = false;
            try {
                orch1.executeSaga("saga-crash-1", steps);
            } catch (SimulatedCrashError e) {
                crashed = true;
            }
            check(crashed, "simulated crash thrown");
            check(comp2Count.get() == 1, "step2 already compensated before crash");
            check(comp1Count.get() == 0, "step1 not yet compensated before crash");
            check(comp3Count.get() == 0, "step3 never compensated");

            // Fresh orchestrator loads log and resumes pending sagas
            SagaOrchestrator orch2 = new SagaOrchestrator(logPath, 1);
            check(orch2.getStatus("saga-crash-1") == SagaStatus.COMPENSATING, "reloaded status is COMPENSATING");

            Map<String, SagaStatus> resumed = orch2.resumePendingSagas(Map.of(
                    "saga-crash-1", steps,
                    "saga-done", doneSteps
            ));
            check(resumed.size() == 1 && resumed.get("saga-crash-1") == SagaStatus.COMPENSATED, "resumed to COMPENSATED: " + resumed);
            check(orch2.getStatus("saga-crash-1") == SagaStatus.COMPENSATED, "status now COMPENSATED");
            check(comp2Count.get() == 1, "step2 MUST NOT be compensated twice! count=" + comp2Count.get());
            check(comp1Count.get() == 1, "step1 compensated exactly once on resume! count=" + comp1Count.get());
            check(comp3Count.get() == 0, "step3 never compensated");
            check(doneRuns.get() == 1, "saga-done untouched during resume");

            // Second resume is a no-op
            Map<String, SagaStatus> resumedAgain = orch2.resumePendingSagas(Map.of("saga-crash-1", steps));
            check(resumedAgain.isEmpty(), "second resume must be empty");
            check(comp1Count.get() == 1 && comp2Count.get() == 1, "zero extra compensations on second resume");
        } finally {
            Files.deleteIfExists(logPath);
            Files.deleteIfExists(tmpDir);
        }
        System.out.println("PASS: testSagaCrashRecoveryMidCompensation");
    }

    private static void testSagaCrashRecoveryMidExecution() throws Exception {
        Path tmpDir = Files.createTempDirectory("saga-crash-exec-");
        Path logPath = tmpDir.resolve("saga.log");
        try {
            List<String> compOrder = Collections.synchronizedList(new ArrayList<>());
            List<SagaStep> steps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "s1"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) { compOrder.add("s1"); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "s2"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) { compOrder.add("s2"); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "s3"; }
                        @Override public void execute(String id) {
                            throw new SimulatedCrashError("crash mid-execution at s3");
                        }
                        @Override public void compensate(String id) { compOrder.add("s3_BAD"); }
                    }
            );

            SagaOrchestrator orch1 = new SagaOrchestrator(logPath, 1);
            boolean crashed = false;
            try {
                orch1.executeSaga("saga-exec-crash", steps);
            } catch (SimulatedCrashError e) {
                crashed = true;
            }
            check(crashed, "exec crash thrown");
            check(compOrder.isEmpty(), "no compensation before restart");

            SagaOrchestrator orch2 = new SagaOrchestrator(logPath, 1);
            check(orch2.getStatus("saga-exec-crash") == SagaStatus.RUNNING, "reloaded RUNNING");
            Map<String, SagaStatus> resumed = orch2.resumePendingSagas(Map.of("saga-exec-crash", steps));
            check(resumed.get("saga-exec-crash") == SagaStatus.COMPENSATED, "resumed RUNNING -> COMPENSATED");
            check(compOrder.equals(List.of("s2", "s1")), "strict reverse compensation of s2, s1: " + compOrder);
            check(orch2.getStatus("saga-exec-crash") == SagaStatus.COMPENSATED, "status COMPENSATED");
        } finally {
            Files.deleteIfExists(logPath);
            Files.deleteIfExists(tmpDir);
        }
        System.out.println("PASS: testSagaCrashRecoveryMidExecution");
    }

    private static void testSagaCompensationFailureAndRecovery() throws Exception {
        Path tmpDir = Files.createTempDirectory("saga-comp-fail-");
        Path logPath = tmpDir.resolve("saga.log");
        try {
            AtomicInteger comp2Count = new AtomicInteger(0);
            AtomicInteger comp1Count = new AtomicInteger(0);
            AtomicBoolean comp1Broken = new AtomicBoolean(true);

            List<SagaStep> steps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "s1"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) throws Exception {
                            if (comp1Broken.get()) {
                                throw new RuntimeException("downstream down");
                            }
                            comp1Count.incrementAndGet();
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "s2"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) { comp2Count.incrementAndGet(); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "s3"; }
                        @Override public void execute(String id) throws Exception { throw new RuntimeException("boom"); }
                        @Override public void compensate(String id) {}
                    }
            );

            SagaOrchestrator orch1 = new SagaOrchestrator(logPath, 1);
            SagaStatus st = orch1.executeSaga("saga-fail-comp", steps);
            check(st == SagaStatus.FAILED, "compensation exhaustion -> FAILED");
            check(comp2Count.get() == 1 && comp1Count.get() == 0, "s2 compensated, s1 failed");
            // Idempotent executeSaga returns FAILED without rerunning
            check(orch1.executeSaga("saga-fail-comp", steps) == SagaStatus.FAILED, "idempotent FAILED");
            check(comp2Count.get() == 1, "s2 not re-compensated on idempotent call");

            // After downstream recovers, fresh orchestrator resumes uncompensated s1 without duplicating s2
            comp1Broken.set(false);
            SagaOrchestrator orch2 = new SagaOrchestrator(logPath, 1);
            Map<String, SagaStatus> resumed = orch2.resumePendingSagas(Map.of("saga-fail-comp", steps));
            check(resumed.get("saga-fail-comp") == SagaStatus.COMPENSATED, "recovered FAILED -> COMPENSATED");
            check(comp2Count.get() == 1 && comp1Count.get() == 1, "s2 still 1, s1 now 1");
        } finally {
            Files.deleteIfExists(logPath);
            Files.deleteIfExists(tmpDir);
        }
        System.out.println("PASS: testSagaCompensationFailureAndRecovery");
    }

    private static void testMarketSellAndEdgeCases() {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("AVAX-USD");
            engine.deposit("b1", "USD", 10_000);
            engine.deposit("b2", "USD", 10_000);
            engine.deposit("s1", "AVAX", 20);
            engine.deposit("s2", "AVAX", 20);

            // Seed 3 bid levels: 105, 102, 100
            engine.submitOrder(new OrderRequest("bid1", "b1", "AVAX-USD", Side.BUY, OrderType.LIMIT, 105, 2, StpMode.NONE));
            engine.submitOrder(new OrderRequest("bid2", "b2", "AVAX-USD", Side.BUY, OrderType.LIMIT, 102, 3, StpMode.NONE));
            engine.submitOrder(new OrderRequest("bid3", "b1", "AVAX-USD", Side.BUY, OrderType.LIMIT, 100, 4, StpMode.NONE));

            // Depth limit check (depth=2)
            OrderBookSnapshot top2 = engine.getOrderBook("AVAX-USD", 2);
            check(top2.bids().size() == 2, "depth=2 limits bids to 2");
            check(top2.bids().get(0).priceTicks() == 105 && top2.bids().get(1).priceTicks() == 102, "descending bid order");

            // Duplicate active orderId rejected
            OrderResult dup = engine.submitOrder(new OrderRequest("bid1", "b2", "AVAX-USD", Side.BUY, OrderType.LIMIT, 99, 1, StpMode.NONE));
            check(dup.status() == OrderStatus.REJECTED, "duplicate active orderId rejected");

            // POST_ONLY crossing own order still rejected
            OrderResult poSelf = engine.submitOrder(new OrderRequest("po_self", "b1", "AVAX-USD", Side.SELL, OrderType.POST_ONLY, 105, 1, StpMode.NONE));
            check(poSelf.status() == OrderStatus.REJECTED, "POST_ONLY crossing own order rejected");

            // MARKET SELL insufficient BASE rejected
            OrderResult mktSellBad = engine.submitOrder(new OrderRequest("ms_bad", "s1", "AVAX-USD", Side.SELL, OrderType.MARKET, 0, 25, StpMode.NONE));
            check(mktSellBad.status() == OrderStatus.REJECTED, "MARKET SELL insufficient base rejected");

            // MARKET SELL sweeping multiple bid levels & partially filling (qty 12 vs 9 available)
            OrderResult mktSell = engine.submitOrder(new OrderRequest("ms1", "s1", "AVAX-USD", Side.SELL, OrderType.MARKET, 0, 12, StpMode.NONE));
            check(mktSell.status() == OrderStatus.PARTIAL && mktSell.filledQty() == 9 && mktSell.remainingQty() == 3, "MARKET SELL partial sweep");
            check(mktSell.trades().size() == 3, "3 trades across bid levels");
            // Proceeds = 2*105 + 3*102 + 4*100 = 210 + 306 + 400 = 916
            check(engine.getBalance("s1", "USD").equals(new BalanceSnapshot(916, 0)), "s1 USD proceeds exact");
            check(engine.getBalance("s1", "AVAX").equals(new BalanceSnapshot(11, 0)), "s1 AVAX unreserved excess 3");
            check(engine.getOrderBook("AVAX-USD", 10).bids().isEmpty(), "all bids swept");
            check(engine.getOrderBook("AVAX-USD", 10).asks().isEmpty(), "MARKET SELL did not rest");

            // MARKET SELL on empty book -> CANCELED, full unreserve
            OrderResult mktSellEmpty = engine.submitOrder(new OrderRequest("ms_empty", "s1", "AVAX-USD", Side.SELL, OrderType.MARKET, 0, 5, StpMode.NONE));
            check(mktSellEmpty.status() == OrderStatus.CANCELED && mktSellEmpty.filledQty() == 0, "MARKET SELL empty canceled");
            check(engine.getBalance("s1", "AVAX").equals(new BalanceSnapshot(11, 0)), "s1 AVAX fully unreserved");

            // SELL-side modifyOrder: reduce preserves FIFO, price drop crosses bid
            engine.submitOrder(new OrderRequest("ask1", "s1", "AVAX-USD", Side.SELL, OrderType.LIMIT, 110, 5, StpMode.NONE));
            engine.submitOrder(new OrderRequest("ask2", "s2", "AVAX-USD", Side.SELL, OrderType.LIMIT, 110, 5, StpMode.NONE));
            OrderResult redAsk = engine.modifyOrder("AVAX-USD", "ask1", 110, 3);
            check(redAsk.status() == OrderStatus.OPEN && redAsk.remainingQty() == 3, "ask1 reduced in place");
            check(engine.getBalance("s1", "AVAX").equals(new BalanceSnapshot(8, 3)), "s1 released 2 AVAX");

            OrderResult buyCheck = engine.submitOrder(new OrderRequest("buy_fifo", "b1", "AVAX-USD", Side.BUY, OrderType.LIMIT, 110, 4, StpMode.NONE));
            check(buyCheck.trades().get(0).sellOrderId().equals("ask1") && buyCheck.trades().get(0).quantity() == 3, "ask1 kept FIFO priority");
            check(buyCheck.trades().get(1).sellOrderId().equals("ask2") && buyCheck.trades().get(1).quantity() == 1, "ask2 filled second");

            // Modify ask2 price downward to cross resting bid
            engine.submitOrder(new OrderRequest("bid_new", "b2", "AVAX-USD", Side.BUY, OrderType.LIMIT, 108, 2, StpMode.NONE));
            OrderResult dropAsk = engine.modifyOrder("AVAX-USD", "ask2", 105, 4);
            check(dropAsk.status() == OrderStatus.PARTIAL && dropAsk.filledQty() == 2 && dropAsk.remainingQty() == 2, "ask2 crossed bid_new");
            check(dropAsk.trades().get(0).priceTicks() == 108, "executed at resting bid price 108");
        }
        System.out.println("PASS: testMarketSellAndEdgeCases");
    }

    private static void testSlowListenerIsolationWithWalEnabled() throws Exception {
        Path tmpDir = Files.createTempDirectory("wal-slow-iso-");
        Path walPath = tmpDir.resolve("iso.wal");
        try {
            String digestBefore;
            try (MatchingEngine engine = new MatchingEngine(walPath)) {
                engine.registerSymbol("SLOW-USD");
                String[] fastSymbols = {"FAST1-USD", "FAST2-USD", "FAST3-USD", "FAST4-USD"};
                for (String s : fastSymbols) {
                    engine.registerSymbol(s);
                }
                engine.deposit("u_buy", "USD", 50_000_000L);
                engine.deposit("u_sell", "SLOW", 100_000L);
                for (String s : fastSymbols) {
                    engine.deposit("u_sell", s.split("-")[0], 100_000L);
                }

                CountDownLatch slowEntered = new CountDownLatch(1);
                AtomicBoolean stopSlow = new AtomicBoolean(false);
                engine.setTradeListener("SLOW-USD", tr -> {
                    slowEntered.countDown();
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });

                ExecutorService slowExec = Executors.newFixedThreadPool(2);
                AtomicLong seq = new AtomicLong(0);
                List<Future<?>> slowF = new ArrayList<>();
                for (int t = 0; t < 2; t++) {
                    slowF.add(slowExec.submit(() -> {
                        while (!stopSlow.get()) {
                            long id = seq.incrementAndGet();
                            engine.submitOrder(new OrderRequest("ws-" + id, "u_sell", "SLOW-USD", Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
                            engine.submitOrder(new OrderRequest("wb-" + id, "u_buy", "SLOW-USD", Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                        }
                    }));
                }

                check(slowEntered.await(5, TimeUnit.SECONDS), "SLOW-USD entered with WAL");

                ExecutorService fastExec = Executors.newFixedThreadPool(4);
                List<Future<?>> fastF = new ArrayList<>();
                long t0 = System.nanoTime();
                for (int i = 0; i < 4; i++) {
                    final String sym = fastSymbols[i];
                    final int tid = i;
                    fastF.add(fastExec.submit(() -> {
                        for (int k = 0; k < 100; k++) {
                            engine.submitOrder(new OrderRequest("wfs-" + tid + "-" + k, "u_sell", sym, Side.SELL, OrderType.LIMIT, 100, 1, StpMode.NONE));
                            engine.submitOrder(new OrderRequest("wfb-" + tid + "-" + k, "u_buy", sym, Side.BUY, OrderType.LIMIT, 100, 1, StpMode.NONE));
                        }
                    }));
                }
                for (Future<?> f : fastF) {
                    f.get(5, TimeUnit.SECONDS);
                }
                long fastMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

                stopSlow.set(true);
                for (Future<?> f : slowF) {
                    f.get(10, TimeUnit.SECONDS);
                }
                fastExec.shutdown();
                slowExec.shutdown();

                System.out.println("METRIC: slow_listener_isolation_with_wal_800_fast_orders_ms=" + fastMs);
                check(fastMs < 300, "Fast symbols with WAL exceeded SLA: " + fastMs + "ms");
                digestBefore = engine.getStateDigest();
            }

            try (MatchingEngine replayed = new MatchingEngine(walPath)) {
                check(digestBefore.equals(replayed.getStateDigest()), "WAL replay after slow-listener stress mismatch");
            }
        } finally {
            Files.deleteIfExists(walPath);
            Files.deleteIfExists(tmpDir);
        }
        System.out.println("PASS: testSlowListenerIsolationWithWalEnabled");
    }

    private static void testSagaDoubleCrashAndStep0Failure() throws Exception {
        Path tmpDir = Files.createTempDirectory("saga-double-crash-");
        Path logPath = tmpDir.resolve("saga.log");
        try {
            // 1. Step 0 failure -> COMPENSATED with 0 compensations
            AtomicInteger s0Comp = new AtomicInteger(0);
            SagaOrchestrator orch0 = new SagaOrchestrator(logPath, 0);
            SagaStatus st0 = orch0.executeSaga("saga-step0-fail", List.of(
                    new SagaStep() {
                        @Override public String name() { return "only"; }
                        @Override public void execute(String id) throws Exception { throw new RuntimeException("immediate fail"); }
                        @Override public void compensate(String id) { s0Comp.incrementAndGet(); }
                    }
            ));
            check(st0 == SagaStatus.COMPENSATED && s0Comp.get() == 0, "step0 fail -> COMPENSATED with 0 comps");

            // 2. Double crash during 4-step saga compensation
            AtomicInteger c1 = new AtomicInteger(0);
            AtomicInteger c2 = new AtomicInteger(0);
            AtomicInteger c3 = new AtomicInteger(0);
            AtomicBoolean crashOnC2 = new AtomicBoolean(true);
            AtomicBoolean crashOnC1 = new AtomicBoolean(true);

            List<SagaStep> steps = List.of(
                    new SagaStep() {
                        @Override public String name() { return "step1"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) {
                            if (crashOnC1.getAndSet(false)) {
                                throw new SimulatedCrashError("crash #2 on step1");
                            }
                            c1.incrementAndGet();
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step2"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) {
                            if (crashOnC2.getAndSet(false)) {
                                throw new SimulatedCrashError("crash #1 on step2");
                            }
                            c2.incrementAndGet();
                        }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step3"; }
                        @Override public void execute(String id) {}
                        @Override public void compensate(String id) { c3.incrementAndGet(); }
                    },
                    new SagaStep() {
                        @Override public String name() { return "step4"; }
                        @Override public void execute(String id) throws Exception { throw new RuntimeException("fail4"); }
                        @Override public void compensate(String id) { throw new AssertionError("step4 must not compensate"); }
                    }
            );

            // Crash #1 after c3 completed
            try {
                orch0.executeSaga("saga-double", steps);
                check(false, "expected crash #1");
            } catch (SimulatedCrashError ignored) {}
            check(c3.get() == 1 && c2.get() == 0 && c1.get() == 0, "after crash #1: only c3 done");

            // Restart #1 -> completes c2, hits Crash #2 on c1
            SagaOrchestrator orch1 = new SagaOrchestrator(logPath, 1);
            try {
                orch1.resumePendingSagas(Map.of("saga-double", steps));
                check(false, "expected crash #2");
            } catch (SimulatedCrashError ignored) {}
            check(c3.get() == 1 && c2.get() == 1 && c1.get() == 0, "after crash #2: c3 not re-run, c2 done");

            // Restart #2 -> completes c1 only -> COMPENSATED
            SagaOrchestrator orch2 = new SagaOrchestrator(logPath, 1);
            Map<String, SagaStatus> res = orch2.resumePendingSagas(Map.of("saga-double", steps));
            check(res.get("saga-double") == SagaStatus.COMPENSATED, "double-crash recovered to COMPENSATED");
            check(c3.get() == 1 && c2.get() == 1 && c1.get() == 1, "each step compensated EXACTLY once across 2 crashes");
        } finally {
            Files.deleteIfExists(logPath);
            Files.deleteIfExists(tmpDir);
        }
        System.out.println("PASS: testSagaDoubleCrashAndStep0Failure");
    }
}
