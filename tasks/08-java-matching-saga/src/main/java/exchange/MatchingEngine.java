package exchange;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Fine-grained concurrent limit order book with price/time priority, STP,
 * exact reservation & price-improvement accounting, per-symbol locks,
 * per-account sorted locks and deterministic WAL event-sourcing replay.
 */
public class MatchingEngine implements AutoCloseable {

    // ------------------------------------------------------------------
    // Book & account data structures (intrusive doubly-linked level lists)
    // ------------------------------------------------------------------

    private static final class RestingOrder {
        final String orderId;
        final String userId;
        final Side side;
        long priceTicks;
        long remaining;
        final StpMode stpMode;
        RestingOrder prev;
        RestingOrder next;
        PriceLevel level;

        RestingOrder(String orderId, String userId, Side side, long priceTicks, long remaining, StpMode stpMode) {
            this.orderId = orderId;
            this.userId = userId;
            this.side = side;
            this.priceTicks = priceTicks;
            this.remaining = remaining;
            this.stpMode = stpMode;
        }
    }

    private static final class PriceLevel {
        final long priceTicks;
        long totalQty;
        int count;
        RestingOrder head;
        RestingOrder tail;

        PriceLevel(long priceTicks) {
            this.priceTicks = priceTicks;
        }
    }

    private static final class SymbolBook {
        final String symbol;
        final String base;
        final String quote;
        final ReentrantLock lock = new ReentrantLock();
        final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Comparator.reverseOrder());
        final TreeMap<Long, PriceLevel> asks = new TreeMap<>();
        final Map<String, RestingOrder> active = new HashMap<>();
        volatile Consumer<Trade> listener;

        SymbolBook(String symbol) {
            this.symbol = symbol;
            int idx = symbol.lastIndexOf('-');
            if (idx > 0 && idx < symbol.length() - 1) {
                this.base = symbol.substring(0, idx);
                this.quote = symbol.substring(idx + 1);
            } else {
                this.base = symbol + "_BASE";
                this.quote = symbol + "_QUOTE";
            }
        }
    }

    private static final class Account {
        final ReentrantLock lock = new ReentrantLock();
        final Map<String, long[]> balances = new HashMap<>(); // asset -> [available, reserved]
    }

    // ------------------------------------------------------------------
    // Engine fields
    // ------------------------------------------------------------------

    private final Map<String, SymbolBook> books = new ConcurrentHashMap<>();
    private final Map<String, Account> accounts = new ConcurrentHashMap<>();
    private final AtomicLong tradeSeq = new AtomicLong(0);
    private final boolean walEnabled;
    // Short critical-section mutex for WAL command commit order (never held during listeners).
    private final Object walCommitMutex = new Object();
    private DataOutputStream walOut;
    private volatile boolean closed = false;

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        this.walEnabled = walPath != null;
        if (walPath != null) {
            try {
                if (walPath.getParent() != null) {
                    Files.createDirectories(walPath.getParent());
                }
                if (Files.exists(walPath) && Files.size(walPath) > 0) {
                    replayWal(walPath);
                }
                this.walOut = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(walPath.toFile(), true)));
            } catch (IOException e) {
                throw new RuntimeException("Failed to initialize WAL at " + walPath, e);
            }
        }
    }

    // ------------------------------------------------------------------
    // Public API
    // ------------------------------------------------------------------

    public void registerSymbol(String symbol) {
        if (symbol == null) return;
        synchronized (walCommitMutex) {
            books.computeIfAbsent(symbol, SymbolBook::new);
            writeRegisterSymbol(symbol);
        }
    }

    public void setTradeListener(String symbol, Consumer<Trade> listener) {
        if (symbol == null) return;
        SymbolBook b = books.computeIfAbsent(symbol, SymbolBook::new);
        b.listener = listener;
    }

    public void deposit(String userId, String asset, long amount) {
        if (userId == null || asset == null) return;
        synchronized (walCommitMutex) {
            depositInternal(userId, asset, amount);
            writeDeposit(userId, asset, amount);
        }
    }

    private void depositInternal(String userId, String asset, long amount) {
        Account acc = accounts.computeIfAbsent(userId, k -> new Account());
        acc.lock.lock();
        try {
            long[] bal = acc.balances.computeIfAbsent(asset, k -> new long[2]);
            bal[0] += amount;
        } finally {
            acc.lock.unlock();
        }
    }

    public BalanceSnapshot getBalance(String userId, String asset) {
        Account acc = accounts.get(userId);
        if (acc == null) return new BalanceSnapshot(0, 0);
        acc.lock.lock();
        try {
            long[] bal = acc.balances.get(asset);
            return bal == null ? new BalanceSnapshot(0, 0) : new BalanceSnapshot(bal[0], bal[1]);
        } finally {
            acc.lock.unlock();
        }
    }

    public OrderResult submitOrder(OrderRequest req) {
        if (walEnabled) {
            List<Trade> trades;
            OrderResult result;
            synchronized (walCommitMutex) {
                result = doSubmitOrder(req);
                writeSubmitOrder(req);
                trades = result.trades();
            }
            // Listener runs outside walCommitMutex so slow symbols never block others.
            SymbolBook b = books.get(req.symbol());
            if (b != null) notifyListener(b.listener, trades);
            return result;
        }
        OrderResult result = doSubmitOrder(req);
        SymbolBook b = books.get(req.symbol());
        if (b != null) notifyListener(b.listener, result.trades());
        return result;
    }

    private OrderResult doSubmitOrder(OrderRequest req) {
        if (req.symbol() == null) return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        SymbolBook b = books.computeIfAbsent(req.symbol(), SymbolBook::new);
        b.lock.lock();
        try {
            return doSubmitOrderInternal(b, req);
        } finally {
            b.lock.unlock();
        }
    }

    public boolean cancelOrder(String symbol, String orderId) {
        if (symbol == null || orderId == null) return false;
        if (walEnabled) {
            synchronized (walCommitMutex) {
                boolean ok = doCancelOrder(symbol, orderId);
                writeCancelOrder(symbol, orderId);
                return ok;
            }
        }
        return doCancelOrder(symbol, orderId);
    }

    private boolean doCancelOrder(String symbol, String orderId) {
        SymbolBook b = books.get(symbol);
        if (b == null) return false;
        b.lock.lock();
        try {
            RestingOrder o = b.active.get(orderId);
            if (o == null || o.level == null) return false;
            removeFromBook(b, o);
            unfreezeOrderRemainder(b, o);
            return true;
        } finally {
            b.lock.unlock();
        }
    }

    public OrderResult modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        if (walEnabled) {
            OrderResult r;
            synchronized (walCommitMutex) {
                r = doModifyOrder(symbol, orderId, newPriceTicks, newQuantity);
                writeModifyOrder(symbol, orderId, newPriceTicks, newQuantity);
            }
            SymbolBook b = books.get(symbol);
            if (b != null) notifyListener(b.listener, r.trades());
            return r;
        }
        OrderResult r = doModifyOrder(symbol, orderId, newPriceTicks, newQuantity);
        SymbolBook b = books.get(symbol);
        if (b != null) notifyListener(b.listener, r.trades());
        return r;
    }

    private OrderResult doModifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        SymbolBook b = books.get(symbol);
        if (b == null) return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        b.lock.lock();
        try {
            RestingOrder o = b.active.get(orderId);
            if (o == null || o.level == null || newQuantity <= 0 || newPriceTicks <= 0) {
                return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
            }

            long oldRem = o.remaining;
            if (newPriceTicks == o.priceTicks && newQuantity < oldRem) {
                // Reduce quantity only: preserve original time priority and release excess reservation.
                if (o.side == Side.BUY) {
                    long delta = o.priceTicks * (oldRem - newQuantity);
                    adjustReservation(o.userId, b.quote, delta, -delta);
                } else {
                    adjustReservation(o.userId, b.base, oldRem - newQuantity, -(oldRem - newQuantity));
                }
                o.level.totalQty -= (oldRem - newQuantity);
                o.remaining = newQuantity;
                return new OrderResult(orderId, OrderStatus.PARTIAL, 0, newQuantity, List.of());
            }

            // Price change or quantity increase: adjust reservation first (reject atomically if insufficient).
            long oldFreezeQuote = o.side == Side.BUY ? o.priceTicks * oldRem : 0;
            long oldFreezeBase = o.side == Side.SELL ? oldRem : 0;
            long newFreezeQuote = o.side == Side.BUY ? newPriceTicks * newQuantity : 0;
            long newFreezeBase = o.side == Side.SELL ? newQuantity : 0;

            Account acc = accounts.computeIfAbsent(o.userId, k -> new Account());
            acc.lock.lock();
            try {
                long[] qBal = acc.balances.computeIfAbsent(b.quote, k -> new long[2]);
                long[] bBal = acc.balances.computeIfAbsent(b.base, k -> new long[2]);
                long extraQ = newFreezeQuote - oldFreezeQuote;
                long extraB = newFreezeBase - oldFreezeBase;
                if (qBal[0] - extraQ < 0 || bBal[0] - extraB < 0) {
                    return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
                }
                qBal[0] -= extraQ;
                qBal[1] += extraQ;
                bBal[0] -= extraB;
                bBal[1] += extraB;
            } finally {
                acc.lock.unlock();
            }

            // Detach from current price level while keeping active map entry.
            detachFromLevel(b, o);
            b.active.remove(o.orderId);
            o.priceTicks = newPriceTicks;
            o.remaining = newQuantity;

            MatchOutcome outcome = matchTaker(b, o.orderId, o.userId, o.side, o.priceTicks, OrderType.LIMIT, o.stpMode, newQuantity);
            long rem = outcome.remaining;
            long filled = newQuantity - rem;

            if (rem == 0) {
                return new OrderResult(orderId, OrderStatus.FILLED, filled, 0, List.copyOf(outcome.trades));
            }
            if (outcome.cancelledByNewest) {
                unfreezeLimitRemainder(b, o.side, o.userId, o.priceTicks, rem);
                return new OrderResult(orderId, filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED, filled, rem, List.copyOf(outcome.trades));
            }
            insertIntoBook(b, o); // re-insert at tail of new price level
            OrderStatus st = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
            return new OrderResult(orderId, st, filled, rem, List.copyOf(outcome.trades));
        } finally {
            b.lock.unlock();
        }
    }

    public OrderBookSnapshot getOrderBook(String symbol, int depth) {
        SymbolBook b = books.get(symbol);
        if (b == null || depth <= 0) return new OrderBookSnapshot(symbol, List.of(), List.of());
        b.lock.lock();
        try {
            List<BookLevel> bids = new ArrayList<>();
            List<BookLevel> asks = new ArrayList<>();
            for (Map.Entry<Long, PriceLevel> e : b.bids.entrySet()) {
                if (bids.size() >= depth) break;
                PriceLevel l = e.getValue();
                if (l.count > 0) bids.add(new BookLevel(l.priceTicks, l.totalQty, l.count));
            }
            for (Map.Entry<Long, PriceLevel> e : b.asks.entrySet()) {
                if (asks.size() >= depth) break;
                PriceLevel l = e.getValue();
                if (l.count > 0) asks.add(new BookLevel(l.priceTicks, l.totalQty, l.count));
            }
            return new OrderBookSnapshot(symbol, bids, asks);
        } finally {
            b.lock.unlock();
        }
    }

    public String getStateDigest() {
        StringBuilder sb = new StringBuilder();
        TreeMap<String, Account> sortedAcc = new TreeMap<>(accounts);
        for (Map.Entry<String, Account> ea : sortedAcc.entrySet()) {
            Account acc = ea.getValue();
            acc.lock.lock();
            try {
                TreeMap<String, long[]> sortedAssets = new TreeMap<>(acc.balances);
                for (Map.Entry<String, long[]> es : sortedAssets.entrySet()) {
                    sb.append("B:").append(ea.getKey()).append('|').append(es.getKey()).append('|')
                            .append(es.getValue()[0]).append('|').append(es.getValue()[1]).append(';');
                }
            } finally {
                acc.lock.unlock();
            }
        }
        sb.append("TS:").append(tradeSeq.get()).append(';');
        TreeMap<String, SymbolBook> sortedBooks = new TreeMap<>(books);
        for (SymbolBook b : sortedBooks.values()) {
            b.lock.lock();
            try {
                sb.append("S:").append(b.symbol).append('[');
                for (PriceLevel l : b.bids.values()) {
                    sb.append('D').append(l.priceTicks).append(':').append(l.totalQty).append(':').append(l.count).append('(');
                    for (RestingOrder o = l.head; o != null; o = o.next) {
                        sb.append(o.orderId).append(',').append(o.remaining).append(',');
                    }
                    sb.append(')');
                }
                sb.append(']');
                for (PriceLevel l : b.asks.values()) {
                    sb.append('A').append(l.priceTicks).append(':').append(l.totalQty).append(':').append(l.count).append('(');
                    for (RestingOrder o = l.head; o != null; o = o.next) {
                        sb.append(o.orderId).append(',').append(o.remaining).append(',');
                    }
                    sb.append(')');
                }
                sb.append(';');
            } finally {
                b.lock.unlock();
            }
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(sb.toString().getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(hash.length * 2);
            for (byte by : hash) hex.append(String.format("%02x", by));
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            return Integer.toHexString(sb.toString().hashCode());
        }
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        synchronized (walCommitMutex) {
            if (walOut != null) {
                try {
                    walOut.flush();
                    walOut.close();
                } catch (IOException ignored) {
                }
                walOut = null;
            }
        }
    }

    // ------------------------------------------------------------------
    // Matching core
    // ------------------------------------------------------------------

    private static final class MatchOutcome {
        final List<Trade> trades = new ArrayList<>();
        long remaining;
        boolean cancelledByNewest;

        MatchOutcome(long remaining) {
            this.remaining = remaining;
        }
    }

    private OrderResult doSubmitOrderInternal(SymbolBook b, OrderRequest req) {
        String orderId = req.orderId();
        StpMode stp = req.stpMode() == null ? StpMode.NONE : req.stpMode();
        if (orderId == null || req.quantity() <= 0 || (req.type() != OrderType.MARKET && req.priceTicks() <= 0)) {
            return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }
        if (b.active.containsKey(orderId)) {
            return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }

        // POST_ONLY: reject if would cross best opposite price.
        if (req.type() == OrderType.POST_ONLY) {
            TreeMap<Long, PriceLevel> opp = req.side() == Side.BUY ? b.asks : b.bids;
            if (!opp.isEmpty()) {
                long bestOpp = opp.firstKey();
                boolean cross = req.side() == Side.BUY ? req.priceTicks() >= bestOpp : req.priceTicks() <= bestOpp;
                if (cross) return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
            }
        }

        // FOK: check total crossable non-STP liquidity before touching anything.
        if (req.type() == OrderType.FOK) {
            long availLiquidity = 0;
            TreeMap<Long, PriceLevel> opp = req.side() == Side.BUY ? b.asks : b.bids;
            for (PriceLevel l : opp.values()) {
                boolean cross = req.side() == Side.BUY ? req.priceTicks() >= l.priceTicks : req.priceTicks() <= l.priceTicks;
                if (!cross) break;
                for (RestingOrder m = l.head; m != null; m = m.next) {
                    if (m.userId.equals(req.userId()) && stp != StpMode.NONE) continue;
                    availLiquidity += m.remaining;
                }
            }
            if (availLiquidity < req.quantity()) {
                return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
            }
        }

        // Reserve funds for non-MARKET orders.
        if (req.type() != OrderType.MARKET) {
            String asset = req.side() == Side.BUY ? b.quote : b.base;
            long freeze = req.side() == Side.BUY ? req.priceTicks() * req.quantity() : req.quantity();
            Account acc = accounts.computeIfAbsent(req.userId(), k -> new Account());
            acc.lock.lock();
            try {
                long[] bal = acc.balances.computeIfAbsent(asset, k -> new long[2]);
                if (bal[0] < freeze) return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
                bal[0] -= freeze;
                bal[1] += freeze;
            } finally {
                acc.lock.unlock();
            }
        }

        MatchOutcome outcome = matchTaker(b, orderId, req.userId(), req.side(), req.priceTicks(), req.type(), stp, req.quantity());
        long rem = outcome.remaining;
        long filled = req.quantity() - rem;
        boolean stpCancelNew = outcome.cancelledByNewest;

        OrderStatus st;
        if ((req.type() == OrderType.LIMIT || req.type() == OrderType.POST_ONLY) && !stpCancelNew) {
            if (rem == 0) st = OrderStatus.FILLED;
            else if (filled > 0) st = OrderStatus.PARTIAL;
            else st = OrderStatus.OPEN;
            if (rem > 0) {
                insertIntoBook(b, new RestingOrder(orderId, req.userId(), req.side(), req.priceTicks(), rem, stp));
            }
        } else {
            st = rem == 0 ? OrderStatus.FILLED : (filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED);
            if (rem > 0 && req.type() != OrderType.MARKET) {
                unfreezeLimitRemainder(b, req.side(), req.userId(), req.priceTicks(), rem);
            }
        }

        // Notify listener after releasing balance locks (outside matching lock when non-WAL? Keep book lock only).
        // To avoid holding book lock during 50ms slow listeners, submitOrder caller notifies outside book lock for non-WAL.
        return new OrderResult(orderId, st, filled, rem, List.copyOf(outcome.trades));
    }

    private MatchOutcome matchTaker(SymbolBook b, String takerOrderId, String takerUser, Side side, long limitPrice,
                                    OrderType type, StpMode stpMode, long qty) {
        MatchOutcome outcome = new MatchOutcome(qty);
        long rem = qty;

        while (rem > 0) {
            TreeMap<Long, PriceLevel> oppMap = side == Side.BUY ? b.asks : b.bids;
            if (oppMap.isEmpty()) break;
            PriceLevel level = oppMap.firstEntry().getValue();
            if (type != OrderType.MARKET) {
                boolean cross = side == Side.BUY ? limitPrice >= level.priceTicks : limitPrice <= level.priceTicks;
                if (!cross) break;
            }
            RestingOrder maker = level.head;
            if (maker == null) {
                if (side == Side.BUY) b.asks.remove(level.priceTicks); else b.bids.remove(level.priceTicks);
                continue;
            }

            // Self-trade protection.
            if (maker.userId.equals(takerUser) && stpMode != StpMode.NONE) {
                if (stpMode == StpMode.CANCEL_NEWEST) {
                    outcome.cancelledByNewest = true;
                    break;
                } else { // CANCEL_OLDEST
                    long mRem = maker.remaining;
                    removeFromBook(b, maker);
                    if (maker.side == Side.BUY) {
                        adjustReservation(maker.userId, b.quote, maker.priceTicks * mRem, -(maker.priceTicks * mRem));
                    } else {
                        adjustReservation(maker.userId, b.base, mRem, -mRem);
                    }
                    continue;
                }
            }

            long mp = maker.priceTicks;
            long fill = Math.min(rem, maker.remaining);

            if (type == OrderType.MARKET && side == Side.BUY) {
                Account buyerAcc = accounts.computeIfAbsent(takerUser, k -> new Account());
                long buyerAvail;
                buyerAcc.lock.lock();
                try {
                    long[] qb = buyerAcc.balances.computeIfAbsent(b.quote, k -> new long[2]);
                    buyerAvail = qb[0];
                } finally {
                    buyerAcc.lock.unlock();
                }
                long afford = mp > 0 ? buyerAvail / mp : fill;
                fill = Math.min(fill, afford);
                if (fill <= 0) break;
            }

            applyFillAccounting(b, maker, side, takerUser, type, limitPrice, mp, fill);
            maker.remaining -= fill;
            if (maker.level != null) maker.level.totalQty -= fill;
            if (maker.remaining == 0) {
                removeFromBook(b, maker);
            }
            rem -= fill;

            String buyOrd = side == Side.BUY ? takerOrderId : maker.orderId;
            String sellOrd = side == Side.SELL ? takerOrderId : maker.orderId;
            String buyerId = side == Side.BUY ? takerUser : maker.userId;
            String sellerId = side == Side.SELL ? takerUser : maker.userId;
            String tradeId = "tr-" + tradeSeq.incrementAndGet();
            Trade tr = new Trade(tradeId, b.symbol, buyOrd, sellOrd, buyerId, sellerId, mp, fill);
            outcome.trades.add(tr);
        }
        outcome.remaining = rem;
        return outcome;
    }

    private void applyFillAccounting(SymbolBook b, RestingOrder maker, Side takerSide, String takerUser,
                                     OrderType takerType, long takerLimit, long makerPrice, long fill) {
        long cost = makerPrice * fill;
        String buyerId = takerSide == Side.BUY ? takerUser : maker.userId;
        String sellerId = takerSide == Side.SELL ? takerUser : maker.userId;

        Account a1 = accounts.computeIfAbsent(buyerId, k -> new Account());
        Account a2 = accounts.computeIfAbsent(sellerId, k -> new Account());

        // Lock accounts in canonical order (by identity of userId string) to prevent AB-BA deadlocks.
        Account first, second;
        if (buyerId.equals(sellerId)) {
            first = a1;
            second = null;
        } else if (buyerId.compareTo(sellerId) < 0) {
            first = a1;
            second = a2;
        } else {
            first = a2;
            second = a1;
        }

        first.lock.lock();
        if (second != null) second.lock.lock();
        try {
            long[] buyQ = a1.balances.computeIfAbsent(b.quote, k -> new long[2]);
            long[] buyB = a1.balances.computeIfAbsent(b.base, k -> new long[2]);
            long[] sellQ = a2.balances.computeIfAbsent(b.quote, k -> new long[2]);
            long[] sellB = a2.balances.computeIfAbsent(b.base, k -> new long[2]);

            if (takerSide == Side.BUY) {
                // Buyer is taker.
                if (takerType != OrderType.MARKET) {
                    buyQ[1] -= takerLimit * fill;
                    buyQ[0] += (takerLimit - makerPrice) * fill;
                } else {
                    buyQ[0] -= cost;
                }
                buyB[0] += fill;
                // Seller is maker (had BASE reserved).
                sellB[1] -= fill;
                sellQ[0] += cost;
            } else {
                // Seller is taker.
                if (takerType != OrderType.MARKET) {
                    sellB[1] -= fill;
                } else {
                    sellB[0] -= fill;
                }
                sellQ[0] += cost;
                // Buyer is maker (had QUOTE reserved).
                buyQ[1] -= cost;
                buyB[0] += fill;
            }
        } finally {
            if (second != null) second.lock.unlock();
            first.lock.unlock();
        }
    }

    private void unfreezeLimitRemainder(SymbolBook b, Side side, String userId, long price, long rem) {
        if (side == Side.BUY) {
            adjustReservation(userId, b.quote, price * rem, -price * rem);
        } else {
            adjustReservation(userId, b.base, rem, -rem);
        }
    }

    private void adjustReservation(String userId, String asset, long availDelta, long reservedDelta) {
        Account acc = accounts.computeIfAbsent(userId, k -> new Account());
        acc.lock.lock();
        try {
            long[] bal = acc.balances.computeIfAbsent(asset, k -> new long[2]);
            bal[0] += availDelta;
            bal[1] += reservedDelta;
        } finally {
            acc.lock.unlock();
        }
    }

    private void unfreezeOrderRemainder(SymbolBook b, RestingOrder o) {
        unfreezeLimitRemainder(b, o.side, o.userId, o.priceTicks, o.remaining);
    }

    private void removeFromBook(SymbolBook b, RestingOrder o) {
        detachFromLevel(b, o);
        b.active.remove(o.orderId);
    }

    private void detachFromLevel(SymbolBook b, RestingOrder o) {
        PriceLevel level = o.level;
        if (level == null) return;
        RestingOrder prev = o.prev;
        RestingOrder next = o.next;
        if (prev != null) prev.next = next; else level.head = next;
        if (next != null) next.prev = prev; else level.tail = prev;
        level.count--;
        o.prev = null;
        o.next = null;
        o.level = null;
        if (level.count == 0) {
            if (o.side == Side.BUY) b.bids.remove(level.priceTicks); else b.asks.remove(level.priceTicks);
        }
    }

    private void insertIntoBook(SymbolBook b, RestingOrder o) {
        TreeMap<Long, PriceLevel> map = o.side == Side.BUY ? b.bids : b.asks;
        PriceLevel level = map.computeIfAbsent(o.priceTicks, PriceLevel::new);
        RestingOrder tail = level.tail;
        if (tail == null) {
            level.head = o;
            level.tail = o;
            o.prev = null;
            o.next = null;
        } else {
            tail.next = o;
            o.prev = tail;
            o.next = null;
            level.tail = o;
        }
        o.level = level;
        level.totalQty += o.remaining;
        level.count++;
        b.active.put(o.orderId, o);
    }

    private void notifyListener(Consumer<Trade> listener, List<Trade> trades) {
        if (listener == null || trades.isEmpty()) return;
        for (Trade t : trades) {
            try {
                listener.accept(t);
            } catch (RuntimeException ignored) {
            }
        }
    }

    // ------------------------------------------------------------------
    // WAL serialization & deterministic replay
    // ------------------------------------------------------------------

    private void writeRegisterSymbol(String symbol) {
        if (walOut == null) return;
        try {
            walOut.writeInt(1);
            walOut.writeUTF(symbol);
            walOut.flush();
        } catch (IOException e) { throw new RuntimeException(e); }
    }

    private void writeDeposit(String userId, String asset, long amount) {
        if (walOut == null) return;
        try {
            walOut.writeInt(2);
            walOut.writeUTF(userId);
            walOut.writeUTF(asset);
            walOut.writeLong(amount);
            walOut.flush();
        } catch (IOException e) { throw new RuntimeException(e); }
    }

    private void writeSubmitOrder(OrderRequest r) {
        if (walOut == null) return;
        try {
            walOut.writeInt(3);
            walOut.writeUTF(r.orderId());
            walOut.writeUTF(r.userId());
            walOut.writeUTF(r.symbol());
            walOut.writeInt(r.side().ordinal());
            walOut.writeInt(r.type().ordinal());
            walOut.writeLong(r.priceTicks());
            walOut.writeLong(r.quantity());
            walOut.writeInt(r.stpMode() == null ? StpMode.NONE.ordinal() : r.stpMode().ordinal());
            walOut.flush();
        } catch (IOException e) { throw new RuntimeException(e); }
    }

    private void writeCancelOrder(String symbol, String orderId) {
        if (walOut == null) return;
        try {
            walOut.writeInt(4);
            walOut.writeUTF(symbol);
            walOut.writeUTF(orderId);
            walOut.flush();
        } catch (IOException e) { throw new RuntimeException(e); }
    }

    private void writeModifyOrder(String symbol, String orderId, long price, long qty) {
        if (walOut == null) return;
        try {
            walOut.writeInt(5);
            walOut.writeUTF(symbol);
            walOut.writeUTF(orderId);
            walOut.writeLong(price);
            walOut.writeLong(qty);
            walOut.flush();
        } catch (IOException e) { throw new RuntimeException(e); }
    }

    private void replayWal(Path walPath) throws IOException {
        Side[] sides = Side.values();
        OrderType[] types = OrderType.values();
        StpMode[] stps = StpMode.values();
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(walPath.toFile())))) {
            while (in.available() > 0) {
                int op = in.readInt();
                switch (op) {
                    case 1 -> {
                        String sym = in.readUTF();
                        books.computeIfAbsent(sym, SymbolBook::new);
                    }
                    case 2 -> {
                        String user = in.readUTF();
                        String asset = in.readUTF();
                        long amt = in.readLong();
                        Account acc = accounts.computeIfAbsent(user, k -> new Account());
                        long[] bal = acc.balances.computeIfAbsent(asset, k -> new long[2]);
                        bal[0] += amt;
                    }
                    case 3 -> {
                        String orderId = in.readUTF();
                        String userId = in.readUTF();
                        String symbol = in.readUTF();
                        Side side = sides[in.readInt()];
                        OrderType type = types[in.readInt()];
                        long price = in.readLong();
                        long qty = in.readLong();
                        StpMode stp = stps[in.readInt()];
                        OrderRequest req = new OrderRequest(orderId, userId, symbol, side, type, price, qty, stp);
                        SymbolBook b = books.computeIfAbsent(symbol, SymbolBook::new);
                        b.lock.lock();
                        try {
                            doSubmitOrderInternal(b, req);
                        } finally {
                            b.lock.unlock();
                        }
                    }
                    case 4 -> {
                        String symbol = in.readUTF();
                        String orderId = in.readUTF();
                        doCancelOrder(symbol, orderId);
                    }
                    case 5 -> {
                        String symbol = in.readUTF();
                        String orderId = in.readUTF();
                        long price = in.readLong();
                        long qty = in.readLong();
                        doModifyOrder(symbol, orderId, price, qty);
                    }
                    default -> throw new IOException("Unknown WAL op: " + op);
                }
            }
        }
    }
}
