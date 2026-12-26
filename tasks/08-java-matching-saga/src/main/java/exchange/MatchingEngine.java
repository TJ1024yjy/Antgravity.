package exchange;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Fine-grained concurrent limit order book with per-symbol locks,
 * sorted-order account locks, exact fund freezing with price-improvement
 * refunds, all order types, STP, and deterministic event-sourced WAL replay.
 */
public class MatchingEngine implements AutoCloseable {

    static final class RestingOrder {
        final String orderId;
        final String userId;
        final Side side;
        final long priceTicks;
        final StpMode stpMode;
        final long seq;
        long remaining;

        RestingOrder(String orderId, String userId, Side side, long priceTicks,
                     StpMode stpMode, long seq, long remaining) {
            this.orderId = orderId;
            this.userId = userId;
            this.side = side;
            this.priceTicks = priceTicks;
            this.stpMode = stpMode;
            this.seq = seq;
            this.remaining = remaining;
        }
    }

    static final class SymbolBook {
        final ReentrantLock lock = new ReentrantLock();
        /** price -> FIFO queue; bids: highest first, asks: lowest first. */
        final TreeMap<Long, LinkedList<RestingOrder>> bids = new TreeMap<>(Comparator.reverseOrder());
        final TreeMap<Long, LinkedList<RestingOrder>> asks = new TreeMap<>();
        final Map<String, RestingOrder> byId = new HashMap<>();
        long seqGen = 0;
    }

    static final class Account {
        final ReentrantLock lock = new ReentrantLock();
        final Map<String, long[]> assets = new HashMap<>(); // asset -> [available, reserved]
    }

    private final ConcurrentMap<String, SymbolBook> books = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Consumer<Trade>> listeners = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final AtomicLong tradeSeq = new AtomicLong(0);
    private final Object walLock = new Object();
    private final Path walPath;
    private BufferedWriter wal;
    private boolean replaying = false;
    private boolean closed = false;

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        this.walPath = walPath;
        if (walPath != null) {
            loadWal(walPath);
            try {
                wal = Files.newBufferedWriter(walPath, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    // ------------------------------------------------------------------ WAL

    private void loadWal(Path path) {
        if (!Files.exists(path)) {
            return;
        }
        replaying = true;
        try (BufferedReader r = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String line;
            while ((line = r.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) {
                    continue;
                }
                Map<String, Object> rec;
                try {
                    rec = MiniJson.parse(line);
                } catch (RuntimeException torn) {
                    continue; // ignore torn tail record
                }
                applyWalRecord(rec);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            replaying = false;
        }
    }

    private void applyWalRecord(Map<String, Object> rec) {
        String op = (String) rec.get("op");
        switch (op) {
            case "reg" -> books.putIfAbsent((String) rec.get("symbol"), new SymbolBook());
            case "dep" -> applyDeposit((String) rec.get("user"), (String) rec.get("asset"), ln(rec.get("amount")));
            case "sub" -> {
                OrderRequest req = new OrderRequest(
                        (String) rec.get("orderId"),
                        (String) rec.get("user"),
                        (String) rec.get("symbol"),
                        Side.valueOf((String) rec.get("side")),
                        OrderType.valueOf((String) rec.get("type")),
                        ln(rec.get("price")),
                        ln(rec.get("qty")),
                        StpMode.valueOf((String) rec.get("stp")));
                submitOrder(req);
            }
            case "cancel" -> cancelOrder((String) rec.get("symbol"), (String) rec.get("orderId"));
            case "modify" -> modifyOrder((String) rec.get("symbol"), (String) rec.get("orderId"),
                    ln(rec.get("price")), ln(rec.get("qty")));
            default -> { }
        }
    }

    private static long ln(Object o) {
        return ((Number) o).longValue();
    }

    private void logLine(String line) {
        if (replaying || wal == null) {
            return;
        }
        synchronized (walLock) {
            try {
                wal.write(line);
                wal.write("\n");
                wal.flush();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    // -------------------------------------------------------------- symbols

    public void registerSymbol(String symbol) {
        boolean added = books.putIfAbsent(symbol, new SymbolBook()) == null;
        if (added) {
            logLine("{\"op\":\"reg\",\"symbol\":" + MiniJson.esc(symbol) + "}");
        }
    }

    public void setTradeListener(String symbol, Consumer<Trade> listener) {
        if (listener == null) {
            listeners.remove(symbol);
        } else {
            listeners.put(symbol, listener);
        }
    }

    // -------------------------------------------------------------- balances

    private Account account(String userId) {
        return accounts.computeIfAbsent(userId, k -> new Account());
    }

    private static long[] asset(Account a, String asset) {
        return a.assets.computeIfAbsent(asset, k -> new long[2]);
    }

    private void applyDeposit(String userId, String asset, long amount) {
        Account a = account(userId);
        a.lock.lock();
        try {
            asset(a, asset)[0] += amount;
        } finally {
            a.lock.unlock();
        }
    }

    public void deposit(String userId, String asset, long amount) {
        applyDeposit(userId, asset, amount);
        logLine("{\"op\":\"dep\",\"user\":" + MiniJson.esc(userId)
                + ",\"asset\":" + MiniJson.esc(asset)
                + ",\"amount\":" + amount + "}");
    }

    public BalanceSnapshot getBalance(String userId, String asset) {
        Account a = accounts.get(userId);
        if (a == null) {
            return new BalanceSnapshot(0, 0);
        }
        a.lock.lock();
        try {
            long[] bal = a.assets.get(asset);
            return bal == null ? new BalanceSnapshot(0, 0)
                    : new BalanceSnapshot(bal[0], bal[1]);
        } finally {
            a.lock.unlock();
        }
    }

    private boolean freeze(String userId, String asset, long amount) {
        if (amount < 0) {
            return false;
        }
        Account a = account(userId);
        a.lock.lock();
        try {
            long[] bal = asset(a, asset);
            if (bal[0] < amount) {
                return false;
            }
            bal[0] -= amount;
            bal[1] += amount;
            return true;
        } finally {
            a.lock.unlock();
        }
    }

    private void unfreeze(String userId, String asset, long amount) {
        if (amount <= 0) {
            return;
        }
        Account a = account(userId);
        a.lock.lock();
        try {
            long[] bal = asset(a, asset);
            bal[1] -= amount;
            bal[0] += amount;
        } finally {
            a.lock.unlock();
        }
    }

    /** deltas: {user, asset, availDelta, reservedDelta}; locks users in sorted order. */
    private void applyDeltas(List<Object[]> deltas) {
        TreeSet<String> users = new TreeSet<>();
        for (Object[] d : deltas) {
            users.add((String) d[0]);
        }
        for (String u : users) {
            account(u).lock.lock();
        }
        try {
            for (Object[] d : deltas) {
                Account a = account((String) d[0]);
                long[] bal = asset(a, (String) d[1]);
                bal[0] += (Long) d[2];
                bal[1] += (Long) d[3];
                assert bal[0] >= 0 : "available must not go negative";
                assert bal[1] >= 0 : "reserved must not go negative";
            }
        } finally {
            for (String u : users) {
                account(u).lock.unlock();
            }
        }
    }

    // -------------------------------------------------------------- order entry

    public OrderResult submitOrder(OrderRequest req) {
        SymbolBook book = books.get(req.symbol());
        OrderResult res;
        if (book == null) {
            res = new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        } else {
            book.lock.lock();
            try {
                res = doSubmitLocked(book, req, false, req.priceTicks(), req.quantity());
            } finally {
                book.lock.unlock();
            }
        }
        if (res.status() != OrderStatus.REJECTED) {
            logLine("{\"op\":\"sub\",\"orderId\":" + MiniJson.esc(req.orderId())
                    + ",\"user\":" + MiniJson.esc(req.userId())
                    + ",\"symbol\":" + MiniJson.esc(req.symbol())
                    + ",\"side\":" + MiniJson.esc(req.side().name())
                    + ",\"type\":" + MiniJson.esc(req.type().name())
                    + ",\"price\":" + req.priceTicks()
                    + ",\"qty\":" + req.quantity()
                    + ",\"stp\":" + MiniJson.esc(req.stpMode().name()) + "}");
        }
        return res;
    }

    private OrderResult doSubmitLocked(SymbolBook book, OrderRequest req,
                                       boolean fromModify, long price, long qty) {
        String[] parts = req.symbol().split("-", 2);
        String base = parts[0];
        String quote = parts.length > 1 ? parts[1] : "";
        if (qty <= 0) {
            return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }
        if (!fromModify && book.byId.containsKey(req.orderId())) {
            return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }
        boolean fok = req.type() == OrderType.FOK;
        StpMode stp = req.stpMode();

        switch (req.type()) {
            case POST_ONLY: {
                if (crossesBest(book, req.side(), price)) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
                }
                String fa = frozenAsset(req.side(), base, quote);
                long amt = frozenAmount(req.side(), price, qty, base, quote);
                if (!freeze(req.userId(), fa, amt)) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
                }
                restOrder(book, req, stp, price, qty);
                return new OrderResult(req.orderId(), OrderStatus.OPEN, 0, qty, List.of());
            }
            case FOK:
            case LIMIT:
            case IOC: {
                if (fok && !fokLiquidity(book, req, price, qty)) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
                }
                String fa = frozenAsset(req.side(), base, quote);
                long amt = frozenAmount(req.side(), price, qty, base, quote);
                if (!freeze(req.userId(), fa, amt)) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
                }
                List<Trade> trades = new ArrayList<>();
                boolean[] takerCancelled = {false};
                long rem = matchFrozen(book, req, price, fok, base, quote, trades, takerCancelled);
                long filled = qty - rem;
                if (fok || takerCancelled[0] || req.type() == OrderType.IOC) {
                    unfreeze(req.userId(), fa, frozenAmount(req.side(), price, rem, base, quote));
                } else if (rem > 0) { // LIMIT rests with funds frozen
                    restOrder(book, req, stp, price, rem);
                }
                OrderStatus st;
                if (fok) {
                    st = rem == 0 ? OrderStatus.FILLED : OrderStatus.CANCELED;
                } else if (takerCancelled[0]) {
                    st = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED;
                } else {
                    st = rem == 0 ? OrderStatus.FILLED
                            : (filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN);
                }
                return new OrderResult(req.orderId(), st, filled, rem, trades);
            }
            case MARKET: {
                List<Trade> trades = new ArrayList<>();
                long rem;
                boolean[] takerCancelled = {false};
                if (req.side() == Side.BUY) {
                    // no upfront freeze: pay from available at actual maker cost
                    rem = matchMarketBuy(book, req, base, quote, qty, trades, takerCancelled);
                } else {
                    if (!freeze(req.userId(), base, qty)) {
                        return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
                    }
                    rem = matchFrozen(book, req, price, true, base, quote, trades, takerCancelled);
                    unfreeze(req.userId(), base, rem);
                }
                long filled = qty - rem;
                OrderStatus st = rem == 0 ? OrderStatus.FILLED
                        : (filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED);
                return new OrderResult(req.orderId(), st, filled, rem, trades);
            }
            default:
                return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }
    }

    private static String frozenAsset(Side side, String base, String quote) {
        return side == Side.BUY ? quote : base;
    }

    private static long frozenAmount(Side side, long price, long qty, String base, String quote) {
        return side == Side.BUY ? price * qty : qty;
    }

    private static boolean crosses(Side takerSide, long takerPrice, long makerPrice) {
        return takerSide == Side.BUY ? takerPrice >= makerPrice : takerPrice <= makerPrice;
    }

    private boolean crossesBest(SymbolBook book, Side side, long price) {
        if (side == Side.BUY) {
            Long best = book.asks.isEmpty() ? null : book.asks.firstKey();
            return best != null && price >= best;
        } else {
            Long best = book.bids.isEmpty() ? null : book.bids.firstKey();
            return best != null && price <= best;
        }
    }

    private boolean fokLiquidity(SymbolBook book, OrderRequest req, long price, long qty) {
        TreeMap<Long, LinkedList<RestingOrder>> opp = req.side() == Side.BUY ? book.asks : book.bids;
        long avail = 0;
        for (Map.Entry<Long, LinkedList<RestingOrder>> e : opp.entrySet()) {
            if (!crosses(req.side(), price, e.getKey())) {
                break;
            }
            for (RestingOrder maker : e.getValue()) {
                if (maker.userId.equals(req.userId()) && req.stpMode() != StpMode.NONE) {
                    continue; // self-trade protected: will not fill
                }
                avail += maker.remaining;
                if (avail >= qty) {
                    return true;
                }
            }
        }
        return avail >= qty;
    }

    private void restOrder(SymbolBook book, OrderRequest req, StpMode stp, long price, long rem) {
        RestingOrder o = new RestingOrder(req.orderId(), req.userId(), req.side(),
                price, stp, ++book.seqGen, rem);
        TreeMap<Long, LinkedList<RestingOrder>> sideMap =
                req.side() == Side.BUY ? book.bids : book.asks;
        sideMap.computeIfAbsent(price, k -> new LinkedList<>()).addLast(o);
        book.byId.put(o.orderId, o);
    }

    private void releaseMakerFunds(RestingOrder maker, String base, String quote) {
        if (maker.side == Side.BUY) {
            unfreeze(maker.userId, quote, maker.priceTicks * maker.remaining);
        } else {
            unfreeze(maker.userId, base, maker.remaining);
        }
    }

    /** Match a frozen-funds taker (LIMIT/IOC/FOK/MARKET-sell) against the book. */
    private long matchFrozen(SymbolBook book, OrderRequest req, long takerPrice, boolean fok,
                             String base, String quote, List<Trade> trades, boolean[] takerCancelled) {
        long rem = req.quantity();
        TreeMap<Long, LinkedList<RestingOrder>> opp = req.side() == Side.BUY ? book.asks : book.bids;
        outer:
        while (rem > 0) {
            Map.Entry<Long, LinkedList<RestingOrder>> e = opp.firstEntry();
            if (e == null) {
                break;
            }
            long mp = e.getKey();
            if (!fok && !crosses(req.side(), takerPrice, mp)) {
                break;
            }
            LinkedList<RestingOrder> lvl = e.getValue();
            Iterator<RestingOrder> it = lvl.iterator();
            while (it.hasNext() && rem > 0) {
                RestingOrder maker = it.next();
                if (maker.userId.equals(req.userId()) && req.stpMode() != StpMode.NONE) {
                    if (fok) {
                        continue; // FOK fills only against non-self liquidity
                    }
                    if (req.stpMode() == StpMode.CANCEL_NEWEST) {
                        takerCancelled[0] = true;
                        break outer;
                    }
                    // CANCEL_OLDEST: cancel the resting maker, keep matching
                    it.remove();
                    book.byId.remove(maker.orderId);
                    releaseMakerFunds(maker, base, quote);
                    continue;
                }
                long q = Math.min(rem, maker.remaining);
                applyLimitFill(req, takerPrice, maker, q, base, quote, trades);
                rem -= q;
                maker.remaining -= q;
                if (maker.remaining == 0) {
                    it.remove();
                    book.byId.remove(maker.orderId);
                }
            }
            if (lvl.isEmpty()) {
                opp.remove(mp);
            }
        }
        return rem;
    }

    /** MARKET buy: no upfront freeze; pay from available at maker price. */
    private long matchMarketBuy(SymbolBook book, OrderRequest req, String base, String quote,
                                long qty, List<Trade> trades, boolean[] takerCancelled) {
        long rem = qty;
        outer:
        while (rem > 0) {
            Map.Entry<Long, LinkedList<RestingOrder>> e = book.asks.firstEntry();
            if (e == null) {
                break;
            }
            long mp = e.getKey();
            LinkedList<RestingOrder> lvl = e.getValue();
            Iterator<RestingOrder> it = lvl.iterator();
            while (it.hasNext() && rem > 0) {
                RestingOrder maker = it.next();
                if (maker.userId.equals(req.userId()) && req.stpMode() != StpMode.NONE) {
                    if (req.stpMode() == StpMode.CANCEL_NEWEST) {
                        takerCancelled[0] = true;
                        break outer;
                    }
                    it.remove();
                    book.byId.remove(maker.orderId);
                    releaseMakerFunds(maker, base, quote);
                    continue;
                }
                long q = Math.min(rem, maker.remaining);
                Account buyer = account(req.userId());
                Account seller = account(maker.userId);
                lockPair(buyer, seller);
                try {
                    long availQuote = asset(buyer, quote)[0];
                    q = Math.min(q, availQuote / mp); // affordable at maker price
                    if (q <= 0) {
                        return rem; // out of funds: stop matching
                    }
                    long[] bq = asset(buyer, quote);
                    long[] bb = asset(buyer, base);
                    long[] sb = asset(seller, base);
                    long[] sq = asset(seller, quote);
                    bq[0] -= mp * q;
                    bb[0] += q;
                    sb[1] -= q;
                    sq[0] += mp * q;
                    assert bq[0] >= 0 && bb[0] >= 0 && sb[1] >= 0 && sq[0] >= 0;
                    Trade tr = newTrade(req, maker, q, mp);
                    trades.add(tr);
                    fireListener(req.symbol(), tr);
                } finally {
                    unlockPair(buyer, seller);
                }
                rem -= q;
                maker.remaining -= q;
                if (maker.remaining == 0) {
                    it.remove();
                    book.byId.remove(maker.orderId);
                }
            }
            if (lvl.isEmpty()) {
                book.asks.remove(mp);
            }
        }
        return rem;
    }

    private void applyLimitFill(OrderRequest taker, long takerPrice, RestingOrder maker,
                                long q, String base, String quote, List<Trade> trades) {
        long mp = maker.priceTicks;
        List<Object[]> deltas = new ArrayList<>(4);
        if (taker.side() == Side.BUY) {
            String buyer = taker.userId();
            String seller = maker.userId;
            deltas.add(new Object[]{buyer, quote, (takerPrice - mp) * q, -takerPrice * q});
            deltas.add(new Object[]{buyer, base, q, 0L});
            deltas.add(new Object[]{seller, quote, mp * q, 0L});
            deltas.add(new Object[]{seller, base, 0L, -q});
            applyDeltas(deltas);
        } else {
            String seller = taker.userId();
            String buyer = maker.userId;
            deltas.add(new Object[]{seller, quote, mp * q, 0L});
            deltas.add(new Object[]{seller, base, 0L, -q});
            deltas.add(new Object[]{buyer, quote, 0L, -mp * q});
            deltas.add(new Object[]{buyer, base, q, 0L});
            applyDeltas(deltas);
        }
        Trade tr = newTrade(taker, maker, q, mp);
        trades.add(tr);
        fireListener(taker.symbol(), tr);
    }

    private Trade newTrade(OrderRequest taker, RestingOrder maker, long q, long mp) {
        String buyOrd = taker.side() == Side.BUY ? taker.orderId() : maker.orderId;
        String sellOrd = taker.side() == Side.SELL ? taker.orderId() : maker.orderId;
        String buyer = taker.side() == Side.BUY ? taker.userId() : maker.userId;
        String seller = taker.side() == Side.SELL ? taker.userId() : maker.userId;
        return new Trade("tr-" + tradeSeq.incrementAndGet(), taker.symbol(),
                buyOrd, sellOrd, buyer, seller, mp, q);
    }

    private void fireListener(String symbol, Trade tr) {
        Consumer<Trade> l = listeners.get(symbol);
        if (l != null) {
            l.accept(tr);
        }
    }

    // -------------------------------------------------------------- cancel / modify

    public boolean cancelOrder(String symbol, String orderId) {
        SymbolBook book = books.get(symbol);
        if (book == null) {
            return false;
        }
        boolean removed;
        book.lock.lock();
        try {
            RestingOrder o = book.byId.get(orderId);
            if (o == null) {
                return false;
            }
            TreeMap<Long, LinkedList<RestingOrder>> sideMap =
                    o.side == Side.BUY ? book.bids : book.asks;
            LinkedList<RestingOrder> lvl = sideMap.get(o.priceTicks);
            if (lvl != null) {
                lvl.remove(o);
                if (lvl.isEmpty()) {
                    sideMap.remove(o.priceTicks);
                }
            }
            book.byId.remove(orderId);
            String[] parts = symbol.split("-", 2);
            releaseMakerFunds(o, parts[0], parts.length > 1 ? parts[1] : "");
            removed = true;
        } finally {
            book.lock.unlock();
        }
        if (removed) {
            logLine("{\"op\":\"cancel\",\"symbol\":" + MiniJson.esc(symbol)
                    + ",\"orderId\":" + MiniJson.esc(orderId) + "}");
        }
        return removed;
    }

    public OrderResult modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        SymbolBook book = books.get(symbol);
        OrderResult res;
        if (book == null) {
            res = new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        } else {
            book.lock.lock();
            try {
                res = doModifyLocked(book, symbol, orderId, newPriceTicks, newQuantity);
            } finally {
                book.lock.unlock();
            }
        }
        if (res.status() != OrderStatus.REJECTED) {
            logLine("{\"op\":\"modify\",\"symbol\":" + MiniJson.esc(symbol)
                    + ",\"orderId\":" + MiniJson.esc(orderId)
                    + ",\"price\":" + newPriceTicks
                    + ",\"qty\":" + newQuantity + "}");
        }
        return res;
    }

    private OrderResult doModifyLocked(SymbolBook book, String symbol, String orderId,
                                       long newPriceTicks, long newQuantity) {
        {

            RestingOrder o = book.byId.get(orderId);
            if (o == null || newQuantity <= 0) {
                return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
            }
            String[] parts = symbol.split("-", 2);
            String base = parts[0];
            String quote = parts.length > 1 ? parts[1] : "";
            String fa = frozenAsset(o.side, base, quote);
            TreeMap<Long, LinkedList<RestingOrder>> sideMap =
                    o.side == Side.BUY ? book.bids : book.asks;

            if (newPriceTicks == o.priceTicks && newQuantity <= o.remaining) {
                // reduce quantity in place: keep time priority
                long diff = o.remaining - newQuantity;
                if (diff > 0) {
                    unfreeze(o.userId, fa, frozenAmount(o.side, o.priceTicks, diff, base, quote));
                    o.remaining = newQuantity;
                }
                return new OrderResult(orderId, OrderStatus.OPEN, 0, o.remaining, List.of());
            }

            // requeue path: remove, refreeze, re-match, rest remainder at tail
            LinkedList<RestingOrder> lvl = sideMap.get(o.priceTicks);
            int idx = lvl == null ? -1 : lvl.indexOf(o);
            if (lvl != null) {
                lvl.remove(o);
                if (lvl.isEmpty()) {
                    sideMap.remove(o.priceTicks);
                }
            }
            book.byId.remove(orderId);
            unfreeze(o.userId, fa, frozenAmount(o.side, o.priceTicks, o.remaining, base, quote));

            long need = frozenAmount(o.side, newPriceTicks, newQuantity, base, quote);
            if (!freeze(o.userId, fa, need)) {
                // restore original order unchanged (refreeze is guaranteed to succeed)
                freeze(o.userId, fa, frozenAmount(o.side, o.priceTicks, o.remaining, base, quote));
                LinkedList<RestingOrder> restored =
                        sideMap.computeIfAbsent(o.priceTicks, k -> new LinkedList<>());
                restored.add(Math.max(idx, 0), o);
                book.byId.put(orderId, o);
                return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
            }

            OrderRequest pseudo = new OrderRequest(orderId, o.userId, symbol, o.side,
                    OrderType.LIMIT, newPriceTicks, newQuantity, o.stpMode);
            List<Trade> trades = new ArrayList<>();
            boolean[] takerCancelled = {false};
            long rem = matchFrozen(book, pseudo, newPriceTicks, false, base, quote, trades, takerCancelled);
            long filled = newQuantity - rem;
            OrderStatus st;
            if (takerCancelled[0]) {
                unfreeze(o.userId, fa, frozenAmount(o.side, newPriceTicks, rem, base, quote));
                st = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED;
            } else {
                if (rem > 0) {
                    restOrder(book, pseudo, o.stpMode, newPriceTicks, rem);
                }
                st = rem == 0 ? OrderStatus.FILLED
                        : (filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN);
            }
            return new OrderResult(orderId, st, filled, rem, trades);
        }
    }

    // -------------------------------------------------------------- views

    public OrderBookSnapshot getOrderBook(String symbol, int depth) {
        SymbolBook book = books.get(symbol);
        List<BookLevel> bids = new ArrayList<>();
        List<BookLevel> asks = new ArrayList<>();
        if (book != null && depth > 0) {
            book.lock.lock();
            try {
                int n = 0;
                for (Map.Entry<Long, LinkedList<RestingOrder>> e : book.bids.entrySet()) {
                    if (n++ >= depth) break;
                    long total = 0;
                    for (RestingOrder o : e.getValue()) total += o.remaining;
                    bids.add(new BookLevel(e.getKey(), total, e.getValue().size()));
                }
                n = 0;
                for (Map.Entry<Long, LinkedList<RestingOrder>> e : book.asks.entrySet()) {
                    if (n++ >= depth) break;
                    long total = 0;
                    for (RestingOrder o : e.getValue()) total += o.remaining;
                    asks.add(new BookLevel(e.getKey(), total, e.getValue().size()));
                }
            } finally {
                book.lock.unlock();
            }
        }
        return new OrderBookSnapshot(symbol, List.copyOf(bids), List.copyOf(asks));
    }

    public String getStateDigest() {
        StringBuilder sb = new StringBuilder(256);
        List<String> symbols = new ArrayList<>(books.keySet());
        java.util.Collections.sort(symbols);
        for (String symbol : symbols) {
            SymbolBook book = books.get(symbol);
            book.lock.lock();
            try {
                sb.append("SYM ").append(symbol);
                sb.append(";B");
                for (Map.Entry<Long, LinkedList<RestingOrder>> e : book.bids.entrySet()) {
                    long total = 0;
                    for (RestingOrder o : e.getValue()) total += o.remaining;
                    sb.append(' ').append(e.getKey()).append(':').append(total)
                            .append(':').append(e.getValue().size());
                }
                sb.append(";A");
                for (Map.Entry<Long, LinkedList<RestingOrder>> e : book.asks.entrySet()) {
                    long total = 0;
                    for (RestingOrder o : e.getValue()) total += o.remaining;
                    sb.append(' ').append(e.getKey()).append(':').append(total)
                            .append(':').append(e.getValue().size());
                }
                sb.append('\n');
            } finally {
                book.lock.unlock();
            }
        }
        List<String> users = new ArrayList<>(accounts.keySet());
        java.util.Collections.sort(users);
        for (String user : users) {
            Account a = accounts.get(user);
            a.lock.lock();
            try {
                List<String> assets = new ArrayList<>(a.assets.keySet());
                java.util.Collections.sort(assets);
                for (String asset : assets) {
                    long[] bal = a.assets.get(asset);
                    sb.append("ACC ").append(user).append('|').append(asset)
                            .append('|').append(bal[0]).append('|').append(bal[1]).append('\n');
                }
            } finally {
                a.lock.unlock();
            }
        }
        return sb.toString();
    }

    // -------------------------------------------------------------- helpers

    private static void lockPair(Account a, Account b) {
        ReentrantLock first = System.identityHashCode(a) <= System.identityHashCode(b) ? a.lock : b.lock;
        ReentrantLock second = first == a.lock ? b.lock : a.lock;
        first.lock();
        second.lock();
    }

    private static void unlockPair(Account a, Account b) {
        a.lock.unlock();
        b.lock.unlock();
    }

    @Override
    public void close() {
        synchronized (walLock) {
            if (wal != null && !closed) {
                try {
                    wal.flush();
                    wal.close();
                } catch (IOException ignored) {
                }
                wal = null;
            }
            closed = true;
        }
    }
}
