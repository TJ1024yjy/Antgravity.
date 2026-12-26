package exchange;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Fine-grained concurrent limit order book matching engine with deterministic
 * effect WAL replay and crash-recoverable accounting.
 */
public class MatchingEngine implements AutoCloseable {
    private static final class RestingOrder {
        final String orderId;
        final String userId;
        final Side side;
        final long priceTicks;
        long remaining;
        long filled;
        final long seq;
        StpMode stpMode;

        RestingOrder(String orderId, String userId, Side side, long priceTicks, long remaining, long seq, StpMode stpMode) {
            this.orderId = orderId;
            this.userId = userId;
            this.side = side;
            this.priceTicks = priceTicks;
            this.remaining = remaining;
            this.seq = seq;
            this.stpMode = stpMode == null ? StpMode.NONE : stpMode;
        }
    }

    private static final class PriceLevel {
        final long price;
        final LinkedHashMap<String, RestingOrder> orders = new LinkedHashMap<>();

        PriceLevel(long price) {
            this.price = price;
        }
    }

    private static final class OrderBook {
        final String symbol;
        final ReentrantLock lock = new ReentrantLock();
        final Map<String, RestingOrder> byId = new HashMap<>();
        final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Comparator.reverseOrder());
        final TreeMap<Long, PriceLevel> asks = new TreeMap<>();

        OrderBook(String symbol) {
            this.symbol = symbol;
        }

        void addExisting(RestingOrder o) {
            byId.put(o.orderId, o);
            TreeMap<Long, PriceLevel> side = o.side == Side.BUY ? bids : asks;
            PriceLevel lvl = side.computeIfAbsent(o.priceTicks, PriceLevel::new);
            lvl.orders.put(o.orderId, o);
        }

        boolean removeExisting(String orderId) {
            RestingOrder o = byId.remove(orderId);
            if (o == null) {
                return false;
            }
            TreeMap<Long, PriceLevel> side = o.side == Side.BUY ? bids : asks;
            PriceLevel lvl = side.get(o.priceTicks);
            if (lvl != null) {
                lvl.orders.remove(orderId);
                if (lvl.orders.isEmpty()) {
                    side.remove(o.priceTicks);
                }
            }
            return true;
        }
    }

    private static final class Account {
        final ReentrantLock lock = new ReentrantLock();
        final Map<String, long[]> assets = new HashMap<>();
    }

    private static final class BookEffect {
        static final int PUT = 1;
        static final int SET_QTY = 2;
        static final int REMOVE = 3;

        int kind;
        String symbol;
        String orderId;
        String userId;
        Side side;
        long price;
        long remaining;
        long filled;
        StpMode stpMode = StpMode.NONE;

        static BookEffect put(String symbol, RestingOrder o) {
            BookEffect e = new BookEffect();
            e.kind = PUT;
            e.symbol = symbol;
            e.orderId = o.orderId;
            e.userId = o.userId;
            e.side = o.side;
            e.price = o.priceTicks;
            e.remaining = o.remaining;
            e.filled = o.filled;
            e.stpMode = o.stpMode;
            return e;
        }

        static BookEffect setQty(String symbol, RestingOrder o) {
            BookEffect e = new BookEffect();
            e.kind = SET_QTY;
            e.symbol = symbol;
            e.orderId = o.orderId;
            e.remaining = o.remaining;
            e.filled = o.filled;
            return e;
        }

        static BookEffect remove(String symbol, String orderId) {
            BookEffect e = new BookEffect();
            e.kind = REMOVE;
            e.symbol = symbol;
            e.orderId = orderId;
            return e;
        }
    }

    private static final class Liquidity {
        long fillable;
        long cost;
    }

    private static final class MatchOutcome {
        long remaining;
        long filled;
        long tradeCost;
        boolean stpCanceledNewest;
        final List<Trade> trades = new ArrayList<>();
    }

    private final ConcurrentHashMap<String, OrderBook> books = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Consumer<Trade>> listeners = new ConcurrentHashMap<>();
    private final AtomicLong tradeSeq = new AtomicLong(0);
    private final AtomicLong arrivalSeq = new AtomicLong(0);
    private final Object walLock = new Object();
    private final Path walPath;
    private DataOutputStream walOut;

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        this.walPath = walPath;
        if (walPath != null) {
            replayWal(walPath);
            try {
                Path abs = walPath.toAbsolutePath();
                Path parent = abs.getParent();
                if (parent != null) {
                    Files.createDirectories(parent);
                }
                walOut = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(
                        walPath, StandardOpenOption.CREATE, StandardOpenOption.APPEND, StandardOpenOption.WRITE)));
            } catch (IOException e) {
                throw new RuntimeException("failed to open WAL: " + walPath, e);
            }
        }
    }

    private Account account(String user) {
        return accounts.computeIfAbsent(user, k -> new Account());
    }

    private OrderBook ensureBook(String symbol) {
        return books.computeIfAbsent(symbol, OrderBook::new);
    }

    private long nextArrivalSeq() {
        return arrivalSeq.incrementAndGet();
    }

    // ------------------------------------------------------------------
    // WAL replay
    // ------------------------------------------------------------------

    private void replayWal(Path path) {
        if (!Files.exists(path)) {
            return;
        }
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(path)))) {
            while (true) {
                int type;
                try {
                    type = in.readByte();
                } catch (EOFException eof) {
                    break;
                }
                if (type == 1) {
                    String symbol = in.readUTF();
                    ensureBook(symbol);
                } else if (type == 2) {
                    String user = in.readUTF();
                    String asset = in.readUTF();
                    long amount = in.readLong();
                    Account acc = account(user);
                    long[] b = acc.assets.computeIfAbsent(asset, k -> new long[2]);
                    b[0] += amount;
                } else if (type == 3) {
                    int tradeCount = in.readInt();
                    if (tradeCount > 0) {
                        tradeSeq.addAndGet(tradeCount);
                    }
                    int deltaCount = in.readInt();
                    for (int i = 0; i < deltaCount; i++) {
                        String user = in.readUTF();
                        String asset = in.readUTF();
                        long da = in.readLong();
                        long dr = in.readLong();
                        Account acc = account(user);
                        long[] b = acc.assets.computeIfAbsent(asset, k -> new long[2]);
                        b[0] += da;
                        b[1] += dr;
                    }
                    int bookCount = in.readInt();
                    for (int i = 0; i < bookCount; i++) {
                        int kind = in.readByte();
                        String symbol = in.readUTF();
                        String orderId = in.readUTF();
                        OrderBook book = ensureBook(symbol);
                        if (kind == BookEffect.PUT) {
                            String userId = in.readUTF();
                            Side side = in.readByte() == 0 ? Side.BUY : Side.SELL;
                            long price = in.readLong();
                            long remaining = in.readLong();
                            long filled = in.readLong();
                            StpMode stp = StpMode.values()[in.readByte()];
                            RestingOrder o = new RestingOrder(orderId, userId, side, price, remaining, nextArrivalSeq(), stp);
                            o.filled = filled;
                            book.addExisting(o);
                        } else if (kind == BookEffect.SET_QTY) {
                            long remaining = in.readLong();
                            long filled = in.readLong();
                            RestingOrder o = book.byId.get(orderId);
                            if (o != null) {
                                o.remaining = remaining;
                                o.filled = filled;
                            }
                        } else if (kind == BookEffect.REMOVE) {
                            book.removeExisting(orderId);
                        } else {
                            throw new IOException("unknown book effect kind " + kind);
                        }
                    }
                } else {
                    break;
                }
            }
        } catch (EOFException partial) {
            // A torn trailing record is ignored; all fully written effects remain.
        } catch (IOException e) {
            throw new RuntimeException("failed to replay WAL: " + path, e);
        }
    }

    private void logRegister(String symbol) {
        synchronized (walLock) {
            if (walOut == null) {
                return;
            }
            try {
                walOut.writeByte(1);
                walOut.writeUTF(symbol);
                walOut.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private void logDeposit(String user, String asset, long amount) {
        synchronized (walLock) {
            if (walOut == null) {
                return;
            }
            try {
                walOut.writeByte(2);
                walOut.writeUTF(user);
                walOut.writeUTF(asset);
                walOut.writeLong(amount);
                walOut.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private void logEffect(int tradeCount, Map<String, Map<String, long[]>> pending, List<BookEffect> bookEffects) {
        synchronized (walLock) {
            if (walOut == null) {
                return;
            }
            try {
                walOut.writeByte(3);
                walOut.writeInt(tradeCount);
                int dc = 0;
                for (Map<String, long[]> byAsset : pending.values()) {
                    dc += byAsset.size();
                }
                walOut.writeInt(dc);
                List<String> users = new ArrayList<>(pending.keySet());
                Collections.sort(users);
                for (String user : users) {
                    Map<String, long[]> byAsset = pending.get(user);
                    List<String> assets = new ArrayList<>(byAsset.keySet());
                    Collections.sort(assets);
                    for (String asset : assets) {
                        long[] d = byAsset.get(asset);
                        walOut.writeUTF(user);
                        walOut.writeUTF(asset);
                        walOut.writeLong(d[0]);
                        walOut.writeLong(d[1]);
                    }
                }
                walOut.writeInt(bookEffects.size());
                for (BookEffect e : bookEffects) {
                    walOut.writeByte(e.kind);
                    walOut.writeUTF(e.symbol);
                    walOut.writeUTF(e.orderId);
                    if (e.kind == BookEffect.PUT) {
                        walOut.writeUTF(e.userId);
                        walOut.writeByte(e.side == Side.BUY ? 0 : 1);
                        walOut.writeLong(e.price);
                        walOut.writeLong(e.remaining);
                        walOut.writeLong(e.filled);
                        walOut.writeByte(e.stpMode.ordinal());
                    } else if (e.kind == BookEffect.SET_QTY) {
                        walOut.writeLong(e.remaining);
                        walOut.writeLong(e.filled);
                    }
                }
                walOut.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    // ------------------------------------------------------------------
    // Accounting helpers
    // ------------------------------------------------------------------

    private static void addDelta(Map<String, Map<String, long[]>> pending, String user, String asset, long dAvail, long dReserved) {
        if (dAvail == 0 && dReserved == 0) {
            return;
        }
        Map<String, long[]> byAsset = pending.computeIfAbsent(user, k -> new LinkedHashMap<>());
        long[] d = byAsset.computeIfAbsent(asset, k -> new long[2]);
        d[0] += dAvail;
        d[1] += dReserved;
    }

    private void applyPending(Map<String, Map<String, long[]>> pending) {
        if (pending.isEmpty()) {
            return;
        }
        List<String> users = new ArrayList<>(pending.keySet());
        Collections.sort(users);
        List<Account> locked = new ArrayList<>(users.size());
        for (String user : users) {
            Account acc = account(user);
            acc.lock.lock();
            locked.add(acc);
        }
        try {
            for (int i = 0; i < users.size(); i++) {
                Account acc = locked.get(i);
                Map<String, long[]> byAsset = pending.get(users.get(i));
                for (Map.Entry<String, long[]> en : byAsset.entrySet()) {
                    long[] bal = acc.assets.computeIfAbsent(en.getKey(), k -> new long[2]);
                    bal[0] += en.getValue()[0];
                    bal[1] += en.getValue()[1];
                    if (bal[0] < 0 || bal[1] < 0) {
                        throw new IllegalStateException("negative balance for " + users.get(i) + "/" + en.getKey()
                                + ": " + bal[0] + "/" + bal[1]);
                    }
                }
            }
        } finally {
            for (int i = locked.size() - 1; i >= 0; i--) {
                locked.get(i).lock.unlock();
            }
        }
    }

    private void commitEffect(Map<String, Map<String, long[]>> pending, List<BookEffect> bookEffects, int tradeCount) {
        commitEffect(Collections.emptyMap(), pending, bookEffects, tradeCount);
    }

    private void commitEffect(Map<String, Map<String, long[]>> preApplied,
                              Map<String, Map<String, long[]>> pending,
                              List<BookEffect> bookEffects, int tradeCount) {
        applyPending(pending);
        if (preApplied.isEmpty()) {
            logEffect(tradeCount, pending, bookEffects);
            return;
        }
        Map<String, Map<String, long[]>> merged = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, long[]>> ue : preApplied.entrySet()) {
            for (Map.Entry<String, long[]> ae : ue.getValue().entrySet()) {
                addDelta(merged, ue.getKey(), ae.getKey(), ae.getValue()[0], ae.getValue()[1]);
            }
        }
        for (Map.Entry<String, Map<String, long[]>> ue : pending.entrySet()) {
            for (Map.Entry<String, long[]> ae : ue.getValue().entrySet()) {
                addDelta(merged, ue.getKey(), ae.getKey(), ae.getValue()[0], ae.getValue()[1]);
            }
        }
        logEffect(tradeCount, merged, bookEffects);
    }

    /** Atomically moves amount from available to reserved, recording the delta. */
    private boolean freeze(Map<String, Map<String, long[]>> preApplied, String user, String asset, long amount) {
        if (amount < 0) {
            return false;
        }
        if (amount == 0) {
            return true;
        }
        Account acc = account(user);
        acc.lock.lock();
        try {
            long[] bal = acc.assets.computeIfAbsent(asset, k -> new long[2]);
            if (bal[0] < amount) {
                return false;
            }
            bal[0] -= amount;
            bal[1] += amount;
        } finally {
            acc.lock.unlock();
        }
        addDelta(preApplied, user, asset, -amount, amount);
        return true;
    }

    // ------------------------------------------------------------------
    // Book helpers
    // ------------------------------------------------------------------

    private static boolean crosses(Side side, long limitPrice, long makerPrice) {
        return side == Side.BUY ? limitPrice >= makerPrice : limitPrice <= makerPrice;
    }

    private static RestingOrder bestOpposite(OrderBook book, Side side) {
        PriceLevel lvl = side == Side.BUY
                ? (book.asks.isEmpty() ? null : book.asks.firstEntry().getValue())
                : (book.bids.isEmpty() ? null : book.bids.firstEntry().getValue());
        if (lvl == null || lvl.orders.isEmpty()) {
            return null;
        }
        return lvl.orders.values().iterator().next();
    }

    private static Liquidity scanLiquidity(OrderBook book, Side side, long limitPrice, boolean market,
                                           long quantity, String userId, StpMode stp) {
        Liquidity res = new Liquidity();
        long need = quantity;
        TreeMap<Long, PriceLevel> opp = side == Side.BUY ? book.asks : book.bids;
        outer:
        for (PriceLevel lvl : opp.values()) {
            if (!market) {
                if (side == Side.BUY && lvl.price > limitPrice) {
                    break;
                }
                if (side == Side.SELL && lvl.price < limitPrice) {
                    break;
                }
            }
            for (RestingOrder o : lvl.orders.values()) {
                if (o.userId.equals(userId)) {
                    if (stp == StpMode.CANCEL_NEWEST) {
                        break outer;
                    }
                    if (stp == StpMode.CANCEL_OLDEST) {
                        continue;
                    }
                }
                long take = Math.min(need, o.remaining);
                res.fillable += take;
                res.cost += take * lvl.price;
                need -= take;
                if (need == 0) {
                    break outer;
                }
            }
        }
        return res;
    }

    private void releaseRestingFrozen(RestingOrder o, String base, String quote,
                                      Map<String, Map<String, long[]>> pending) {
        if (o.side == Side.BUY) {
            long rel = o.priceTicks * o.remaining;
            addDelta(pending, o.userId, quote, rel, -rel);
        } else {
            long rel = o.remaining;
            addDelta(pending, o.userId, base, rel, -rel);
        }
    }

    private MatchOutcome runMatching(OrderBook book, String orderId, String userId, Side side,
                                     long limitPrice, boolean market, long quantity, StpMode stp,
                                     String base, String quote,
                                     Map<String, Map<String, long[]>> pending, List<BookEffect> bookEffects) {
        MatchOutcome out = new MatchOutcome();
        out.remaining = quantity;
        while (out.remaining > 0) {
            TreeMap<Long, PriceLevel> opp = side == Side.BUY ? book.asks : book.bids;
            if (opp.isEmpty()) {
                break;
            }
            PriceLevel lvl = opp.firstEntry().getValue();
            if (!market) {
                if (side == Side.BUY && lvl.price > limitPrice) {
                    break;
                }
                if (side == Side.SELL && lvl.price < limitPrice) {
                    break;
                }
            }
            if (lvl.orders.isEmpty()) {
                opp.remove(lvl.price);
                continue;
            }
            RestingOrder maker = lvl.orders.values().iterator().next();
            if (maker.userId.equals(userId) && stp != StpMode.NONE) {
                if (stp == StpMode.CANCEL_NEWEST) {
                    out.stpCanceledNewest = true;
                    break;
                }
                // CANCEL_OLDEST: cancel the resting maker and keep matching.
                book.removeExisting(maker.orderId);
                bookEffects.add(BookEffect.remove(book.symbol, maker.orderId));
                releaseRestingFrozen(maker, base, quote, pending);
                continue;
            }
            long fill = Math.min(out.remaining, maker.remaining);
            long tradePrice = maker.priceTicks;
            String buyerId;
            String sellerId;
            String buyOrderId;
            String sellOrderId;
            if (side == Side.BUY) {
                buyerId = userId;
                sellerId = maker.userId;
                buyOrderId = orderId;
                sellOrderId = maker.orderId;
                long improvement = (!market && limitPrice > tradePrice) ? (limitPrice - tradePrice) * fill : 0;
                long reservedDecrease = market ? tradePrice * fill : limitPrice * fill;
                addDelta(pending, buyerId, quote, improvement, -reservedDecrease);
                addDelta(pending, buyerId, base, fill, 0);
                addDelta(pending, sellerId, base, 0, -fill);
                addDelta(pending, sellerId, quote, tradePrice * fill, 0);
            } else {
                buyerId = maker.userId;
                sellerId = userId;
                buyOrderId = maker.orderId;
                sellOrderId = orderId;
                addDelta(pending, buyerId, quote, 0, -tradePrice * fill);
                addDelta(pending, buyerId, base, fill, 0);
                addDelta(pending, sellerId, base, 0, -fill);
                addDelta(pending, sellerId, quote, tradePrice * fill, 0);
            }
            out.tradeCost += tradePrice * fill;
            out.filled += fill;
            out.remaining -= fill;
            maker.remaining -= fill;
            maker.filled += fill;
            if (maker.remaining == 0) {
                book.removeExisting(maker.orderId);
                bookEffects.add(BookEffect.remove(book.symbol, maker.orderId));
            } else {
                bookEffects.add(BookEffect.setQty(book.symbol, maker));
            }
            Trade tr = new Trade("tr-" + tradeSeq.incrementAndGet(), book.symbol,
                    buyOrderId, sellOrderId, buyerId, sellerId, tradePrice, fill);
            out.trades.add(tr);
        }
        return out;
    }

    private void notifyTrades(String symbol, List<Trade> trades) {
        if (trades.isEmpty()) {
            return;
        }
        Consumer<Trade> l = listeners.get(symbol);
        if (l == null) {
            return;
        }
        for (Trade t : trades) {
            try {
                l.accept(t);
            } catch (RuntimeException ignored) {
                // A misbehaving listener must not corrupt the matching engine.
            }
        }
    }

    private static OrderResult rejected(String orderId) {
        return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
    }

    // ------------------------------------------------------------------
    // Public API
    // ------------------------------------------------------------------

    public void registerSymbol(String symbol) {
        if (symbol == null || symbol.isBlank()) {
            return;
        }
        ensureBook(symbol);
        logRegister(symbol);
    }

    public void setTradeListener(String symbol, Consumer<Trade> listener) {
        if (symbol == null) {
            return;
        }
        if (listener == null) {
            listeners.remove(symbol);
        } else {
            listeners.put(symbol, listener);
        }
    }

    public void deposit(String userId, String asset, long amount) {
        if (userId == null || asset == null) {
            return;
        }
        Account acc = account(userId);
        acc.lock.lock();
        try {
            long[] b = acc.assets.computeIfAbsent(asset, k -> new long[2]);
            b[0] += amount;
        } finally {
            acc.lock.unlock();
        }
        logDeposit(userId, asset, amount);
    }

    public BalanceSnapshot getBalance(String userId, String asset) {
        if (userId == null || asset == null) {
            return new BalanceSnapshot(0, 0);
        }
        Account acc = accounts.get(userId);
        if (acc == null) {
            return new BalanceSnapshot(0, 0);
        }
        acc.lock.lock();
        try {
            long[] b = acc.assets.get(asset);
            return b == null ? new BalanceSnapshot(0, 0) : new BalanceSnapshot(b[0], b[1]);
        } finally {
            acc.lock.unlock();
        }
    }

    public OrderResult submitOrder(OrderRequest req) {
        if (req == null) {
            return rejected(null);
        }
        String orderId = req.orderId();
        if (req.symbol() == null || orderId == null || req.userId() == null
                || req.side() == null || req.type() == null || req.quantity() <= 0) {
            return rejected(orderId);
        }
        String[] parts = req.symbol().split("-");
        if (parts.length != 2 || parts[0].isEmpty() || parts[1].isEmpty()) {
            return rejected(orderId);
        }
        String base = parts[0];
        String quote = parts[1];
        OrderBook book = books.get(req.symbol());
        if (book == null) {
            return rejected(orderId);
        }
        OrderType type = req.type();
        Side side = req.side();
        StpMode stp = req.stpMode() == null ? StpMode.NONE : req.stpMode();
        if (type != OrderType.MARKET && req.priceTicks() <= 0) {
            return rejected(orderId);
        }

        book.lock.lock();
        try {
            if (book.byId.containsKey(orderId)) {
                return rejected(orderId);
            }
            Map<String, Map<String, long[]>> preApplied = new LinkedHashMap<>();
            Map<String, Map<String, long[]>> pending = new LinkedHashMap<>();
            List<BookEffect> bookEffects = new ArrayList<>();
            String takerAsset = side == Side.BUY ? quote : base;

            if (type == OrderType.POST_ONLY) {
                RestingOrder best = bestOpposite(book, side);
                if (best != null && crosses(side, req.priceTicks(), best.priceTicks)) {
                    return rejected(orderId);
                }
                long needFreeze = side == Side.BUY ? req.priceTicks() * req.quantity() : req.quantity();
                if (!freeze(preApplied, req.userId(), takerAsset, needFreeze)) {
                    return rejected(orderId);
                }
                RestingOrder ro = new RestingOrder(orderId, req.userId(), side, req.priceTicks(),
                        req.quantity(), nextArrivalSeq(), stp);
                book.addExisting(ro);
                bookEffects.add(BookEffect.put(book.symbol, ro));
                commitEffect(preApplied, pending, bookEffects, 0);
                return new OrderResult(orderId, OrderStatus.OPEN, 0, req.quantity(), List.of());
            }

            boolean market = type == OrderType.MARKET;

            if (type == OrderType.FOK) {
                Liquidity liq = scanLiquidity(book, side, req.priceTicks(), false, req.quantity(), req.userId(), stp);
                if (liq.fillable < req.quantity()) {
                    return rejected(orderId);
                }
            }

            long marketBuyFrozen = 0;
            long needFreeze = side == Side.BUY
                    ? (market ? 0 : req.priceTicks() * req.quantity())
                    : req.quantity();
            if (market && side == Side.BUY) {
                Liquidity liq = scanLiquidity(book, side, req.priceTicks(), true, req.quantity(), req.userId(), stp);
                marketBuyFrozen = liq.cost;
                needFreeze = marketBuyFrozen;
            }
            if (!freeze(preApplied, req.userId(), takerAsset, needFreeze)) {
                return rejected(orderId);
            }

            MatchOutcome mo = runMatching(book, orderId, req.userId(), side, req.priceTicks(), market,
                    req.quantity(), stp, base, quote, pending, bookEffects);

            long rem = mo.remaining;
            if (rem > 0) {
                boolean releaseTaker = false;
                if (type == OrderType.LIMIT && !mo.stpCanceledNewest) {
                    RestingOrder ro = new RestingOrder(orderId, req.userId(), side, req.priceTicks(),
                            rem, nextArrivalSeq(), stp);
                    ro.filled = mo.filled;
                    book.addExisting(ro);
                    bookEffects.add(BookEffect.put(book.symbol, ro));
                } else {
                    releaseTaker = true;
                }
                if (releaseTaker) {
                    if (side == Side.BUY) {
                        long release = market
                                ? Math.max(0, marketBuyFrozen - mo.tradeCost)
                                : req.priceTicks() * rem;
                        if (release > 0) {
                            addDelta(pending, req.userId(), quote, release, -release);
                        }
                    } else {
                        addDelta(pending, req.userId(), base, rem, -rem);
                    }
                }
            }

            commitEffect(preApplied, pending, bookEffects, mo.trades.size());
            notifyTrades(book.symbol, mo.trades);

            OrderStatus status;
            if (rem == 0) {
                status = OrderStatus.FILLED;
            } else if (mo.filled > 0) {
                status = OrderStatus.PARTIAL;
            } else if (type == OrderType.LIMIT && !mo.stpCanceledNewest) {
                status = OrderStatus.OPEN;
            } else {
                status = OrderStatus.CANCELED;
            }
            return new OrderResult(orderId, status, mo.filled, rem, mo.trades);
        } finally {
            book.lock.unlock();
        }
    }

    public boolean cancelOrder(String symbol, String orderId) {
        if (symbol == null || orderId == null) {
            return false;
        }
        String[] parts = symbol.split("-");
        if (parts.length != 2) {
            return false;
        }
        OrderBook book = books.get(symbol);
        if (book == null) {
            return false;
        }
        book.lock.lock();
        try {
            RestingOrder o = book.byId.get(orderId);
            if (o == null) {
                return false;
            }
            book.removeExisting(orderId);
            Map<String, Map<String, long[]>> pending = new LinkedHashMap<>();
            List<BookEffect> bookEffects = new ArrayList<>();
            bookEffects.add(BookEffect.remove(symbol, orderId));
            if (o.side == Side.BUY) {
                long rel = o.priceTicks * o.remaining;
                addDelta(pending, o.userId, parts[1], rel, -rel);
            } else {
                long rel = o.remaining;
                addDelta(pending, o.userId, parts[0], rel, -rel);
            }
            commitEffect(pending, bookEffects, 0);
            return true;
        } finally {
            book.lock.unlock();
        }
    }

    public OrderResult modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        if (symbol == null || orderId == null) {
            return rejected(orderId);
        }
        String[] parts = symbol.split("-");
        if (parts.length != 2) {
            return rejected(orderId);
        }
        String base = parts[0];
        String quote = parts[1];
        OrderBook book = books.get(symbol);
        if (book == null) {
            return rejected(orderId);
        }
        book.lock.lock();
        try {
            RestingOrder old = book.byId.get(orderId);
            if (old == null) {
                return rejected(orderId);
            }
            if (newPriceTicks <= 0 || newQuantity <= 0) {
                return rejected(orderId);
            }
            if (old.priceTicks == newPriceTicks && newQuantity < old.remaining) {
                long diff = old.remaining - newQuantity;
                Map<String, Map<String, long[]>> pending = new LinkedHashMap<>();
                List<BookEffect> bookEffects = new ArrayList<>();
                if (old.side == Side.BUY) {
                    long release = diff * old.priceTicks;
                    addDelta(pending, old.userId, quote, release, -release);
                } else {
                    addDelta(pending, old.userId, base, diff, -diff);
                }
                old.remaining = newQuantity;
                bookEffects.add(BookEffect.setQty(symbol, old));
                commitEffect(pending, bookEffects, 0);
                OrderStatus st = old.filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
                return new OrderResult(orderId, st, old.filled, newQuantity, List.of());
            }
            if (old.priceTicks == newPriceTicks && newQuantity == old.remaining) {
                OrderStatus st = old.filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
                return new OrderResult(orderId, st, old.filled, newQuantity, List.of());
            }

            // Price change or quantity increase: re-queue at the tail after matching.
            long oldReserved = old.side == Side.BUY ? old.priceTicks * old.remaining : old.remaining;
            long newRequired = old.side == Side.BUY ? newPriceTicks * newQuantity : newQuantity;
            long extra = newRequired - oldReserved;
            Map<String, Map<String, long[]>> preApplied = new LinkedHashMap<>();
            Map<String, Map<String, long[]>> pending = new LinkedHashMap<>();
            String asset = old.side == Side.BUY ? quote : base;
            if (extra > 0) {
                Account acc = account(old.userId);
                acc.lock.lock();
                try {
                    long[] bal = acc.assets.computeIfAbsent(asset, k -> new long[2]);
                    if (bal[0] < extra) {
                        return rejected(orderId);
                    }
                    bal[0] -= extra;
                    bal[1] += extra;
                } finally {
                    acc.lock.unlock();
                }
                addDelta(preApplied, old.userId, asset, -extra, extra);
            } else if (extra < 0) {
                long release = -extra;
                addDelta(pending, old.userId, asset, release, -release);
            }

            List<BookEffect> bookEffects = new ArrayList<>();
            book.removeExisting(orderId);
            bookEffects.add(BookEffect.remove(symbol, orderId));

            MatchOutcome mo = runMatching(book, orderId, old.userId, old.side, newPriceTicks, false,
                    newQuantity, old.stpMode, base, quote, pending, bookEffects);
            long rem = mo.remaining;
            if (rem > 0) {
                if (mo.stpCanceledNewest) {
                    if (old.side == Side.BUY) {
                        long release = newPriceTicks * rem;
                        addDelta(pending, old.userId, quote, release, -release);
                    } else {
                        addDelta(pending, old.userId, base, rem, -rem);
                    }
                } else {
                    RestingOrder ro = new RestingOrder(orderId, old.userId, old.side, newPriceTicks,
                            rem, nextArrivalSeq(), old.stpMode);
                    ro.filled = old.filled + mo.filled;
                    book.addExisting(ro);
                    bookEffects.add(BookEffect.put(symbol, ro));
                }
            }
            commitEffect(preApplied, pending, bookEffects, mo.trades.size());
            notifyTrades(symbol, mo.trades);

            OrderStatus status;
            if (rem == 0) {
                status = OrderStatus.FILLED;
            } else if (mo.filled > 0) {
                status = OrderStatus.PARTIAL;
            } else if (mo.stpCanceledNewest) {
                status = OrderStatus.CANCELED;
            } else {
                status = OrderStatus.OPEN;
            }
            return new OrderResult(orderId, status, mo.filled, rem, mo.trades);
        } finally {
            book.lock.unlock();
        }
    }

    public OrderBookSnapshot getOrderBook(String symbol, int depth) {
        if (symbol == null) {
            return new OrderBookSnapshot(null, List.of(), List.of());
        }
        OrderBook book = books.get(symbol);
        if (book == null) {
            return new OrderBookSnapshot(symbol, List.of(), List.of());
        }
        int limit = depth <= 0 ? Integer.MAX_VALUE : depth;
        book.lock.lock();
        try {
            List<BookLevel> bids = new ArrayList<>();
            List<BookLevel> asks = new ArrayList<>();
            int count = 0;
            for (PriceLevel lvl : book.bids.values()) {
                if (count++ >= limit) {
                    break;
                }
                long total = 0;
                for (RestingOrder o : lvl.orders.values()) {
                    total += o.remaining;
                }
                bids.add(new BookLevel(lvl.price, total, lvl.orders.size()));
            }
            count = 0;
            for (PriceLevel lvl : book.asks.values()) {
                if (count++ >= limit) {
                    break;
                }
                long total = 0;
                for (RestingOrder o : lvl.orders.values()) {
                    total += o.remaining;
                }
                asks.add(new BookLevel(lvl.price, total, lvl.orders.size()));
            }
            return new OrderBookSnapshot(symbol, bids, asks);
        } finally {
            book.lock.unlock();
        }
    }

    public String getStateDigest() {
        StringBuilder sb = new StringBuilder();
        List<String> syms = new ArrayList<>(books.keySet());
        Collections.sort(syms);
        for (String sym : syms) {
            OrderBook book = books.get(sym);
            book.lock.lock();
            try {
                sb.append("S:").append(sym).append('{');
                sb.append("B[");
                for (PriceLevel lvl : book.bids.values()) {
                    sb.append(lvl.price).append(':');
                    for (RestingOrder o : lvl.orders.values()) {
                        sb.append(o.orderId).append(',').append(o.userId).append(',')
                                .append(o.remaining).append(';');
                    }
                }
                sb.append("]A[");
                for (PriceLevel lvl : book.asks.values()) {
                    sb.append(lvl.price).append(':');
                    for (RestingOrder o : lvl.orders.values()) {
                        sb.append(o.orderId).append(',').append(o.userId).append(',')
                                .append(o.remaining).append(';');
                    }
                }
                sb.append("]}");
            } finally {
                book.lock.unlock();
            }
        }
        List<String> users = new ArrayList<>(accounts.keySet());
        Collections.sort(users);
        for (String user : users) {
            Account acc = accounts.get(user);
            acc.lock.lock();
            try {
                sb.append("U:").append(user).append('{');
                List<String> assets = new ArrayList<>(acc.assets.keySet());
                Collections.sort(assets);
                for (String asset : assets) {
                    long[] b = acc.assets.get(asset);
                    sb.append(asset).append('=').append(b[0]).append(',').append(b[1]).append(';');
                }
                sb.append('}');
            } finally {
                acc.lock.unlock();
            }
        }
        sb.append("T:").append(tradeSeq.get());
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(sb.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16));
                hex.append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        } catch (Exception e) {
            return Integer.toHexString(sb.toString().hashCode());
        }
    }

    @Override
    public void close() {
        synchronized (walLock) {
            if (walOut != null) {
                try {
                    walOut.flush();
                    walOut.close();
                } catch (IOException ignored) {
                } finally {
                    walOut = null;
                }
            }
        }
    }
}
