package exchange;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Naive single-locked prototype matching engine (only passes basic smoke test).
 */
public class MatchingEngine implements AutoCloseable {
    private static final class RestingOrder {
        final String orderId;
        final String userId;
        final Side side;
        final long priceTicks;
        long remaining;

        RestingOrder(String orderId, String userId, Side side, long priceTicks, long remaining) {
            this.orderId = orderId;
            this.userId = userId;
            this.side = side;
            this.priceTicks = priceTicks;
            this.remaining = remaining;
        }
    }

    private final Map<String, Map<String, long[]>> balances = new HashMap<>(); // user -> asset -> [avail, reserved]
    private final Map<String, List<RestingOrder>> books = new HashMap<>();
    private final Map<String, Consumer<Trade>> listeners = new HashMap<>();
    private final AtomicLong tradeSeq = new AtomicLong(0);

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        // Prototype ignores WAL
    }

    public synchronized void registerSymbol(String symbol) {
        books.putIfAbsent(symbol, new ArrayList<>());
    }

    public synchronized void setTradeListener(String symbol, Consumer<Trade> listener) {
        listeners.put(symbol, listener);
    }

    public synchronized void deposit(String userId, String asset, long amount) {
        long[] bal = balances.computeIfAbsent(userId, k -> new HashMap<>())
                .computeIfAbsent(asset, k -> new long[2]);
        bal[0] += amount;
    }

    public synchronized BalanceSnapshot getBalance(String userId, String asset) {
        long[] bal = balances.getOrDefault(userId, Map.of()).get(asset);
        return bal == null ? new BalanceSnapshot(0, 0) : new BalanceSnapshot(bal[0], bal[1]);
    }

    public synchronized OrderResult submitOrder(OrderRequest req) {
        String[] parts = req.symbol().split("-");
        String base = parts[0];
        String quote = parts[1];
        List<RestingOrder> book = books.computeIfAbsent(req.symbol(), k -> new ArrayList<>());

        List<Trade> trades = new ArrayList<>();
        long rem = req.quantity();

        Iterator<RestingOrder> it = book.iterator();
        while (it.hasNext() && rem > 0) {
            RestingOrder maker = it.next();
            if (maker.side == req.side()) {
                continue;
            }
            boolean crosses = req.side() == Side.BUY
                    ? req.priceTicks() >= maker.priceTicks
                    : req.priceTicks() <= maker.priceTicks;
            if (!crosses) {
                continue;
            }
            long fill = Math.min(rem, maker.remaining);
            rem -= fill;
            maker.remaining -= fill;

            String buyOrd = req.side() == Side.BUY ? req.orderId() : maker.orderId;
            String sellOrd = req.side() == Side.SELL ? req.orderId() : maker.orderId;
            String buyer = req.side() == Side.BUY ? req.userId() : maker.userId;
            String seller = req.side() == Side.SELL ? req.userId() : maker.userId;

            long cost = maker.priceTicks * fill;
            deposit(buyer, base, fill);
            deposit(buyer, quote, -cost);
            deposit(seller, quote, cost);
            deposit(seller, base, -fill);

            Trade tr = new Trade("tr-" + tradeSeq.incrementAndGet(), req.symbol(), buyOrd, sellOrd, buyer, seller, maker.priceTicks, fill);
            trades.add(tr);
            Consumer<Trade> l = listeners.get(req.symbol());
            if (l != null) {
                l.accept(tr);
            }
            if (maker.remaining == 0) {
                it.remove();
            }
        }

        if (rem > 0) {
            book.add(new RestingOrder(req.orderId(), req.userId(), req.side(), req.priceTicks(), rem));
        }

        long filled = req.quantity() - rem;
        OrderStatus st = rem == 0 ? OrderStatus.FILLED : (filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN);
        return new OrderResult(req.orderId(), st, filled, rem, trades);
    }

    public synchronized boolean cancelOrder(String symbol, String orderId) {
        List<RestingOrder> book = books.get(symbol);
        if (book == null) {
            return false;
        }
        return book.removeIf(o -> o.orderId.equals(orderId));
    }

    public synchronized OrderResult modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
    }

    public synchronized OrderBookSnapshot getOrderBook(String symbol, int depth) {
        return new OrderBookSnapshot(symbol, List.of(), List.of());
    }

    public synchronized String getStateDigest() {
        return "prototype";
    }

    @Override
    public void close() {}
}
