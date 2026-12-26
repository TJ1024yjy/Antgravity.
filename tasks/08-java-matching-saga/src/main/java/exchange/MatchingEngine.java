package exchange;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Fine-grained concurrent limit order book with deterministic WAL event sourcing.
 *
 * Lock order: per-symbol book lock, then account locks in ascending userId order.
 * No global coarse lock is acquired on the trading path.
 */
public class MatchingEngine implements AutoCloseable {
    private static final class Balance {
        volatile long available;
        volatile long reserved;
    }

    private static final class Account {
        final ReentrantLock lock = new ReentrantLock();
        final Map<String, Balance> balances = new HashMap<>();
    }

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

    private static final class SymbolBook {
        final String symbol;
        final String base;
        final String quote;
        final ReentrantLock lock = new ReentrantLock();
        final NavigableMap<Long, ArrayDeque<RestingOrder>> bids =
                new TreeMap<>(Comparator.reverseOrder());
        final NavigableMap<Long, ArrayDeque<RestingOrder>> asks = new TreeMap<>();
        final Map<String, RestingOrder> byId = new HashMap<>();

        SymbolBook(String symbol) {
            this.symbol = symbol;
            String[] parts = symbol.split("-", 2);
            if (parts.length != 2 || parts[0].isEmpty() || parts[1].isEmpty()) {
                throw new IllegalArgumentException("invalid symbol: " + symbol);
            }
            this.base = parts[0];
            this.quote = parts[1];
        }

        NavigableMap<Long, ArrayDeque<RestingOrder>> opposite(Side side) {
            return side == Side.BUY ? asks : bids;
        }

        NavigableMap<Long, ArrayDeque<RestingOrder>> own(Side side) {
            return side == Side.BUY ? bids : asks;
        }

        void add(RestingOrder o) {
            own(o.side).computeIfAbsent(o.priceTicks, k -> new ArrayDeque<>()).addLast(o);
            byId.put(o.orderId, o);
        }

        void remove(RestingOrder o) {
            ArrayDeque<RestingOrder> q = own(o.side).get(o.priceTicks);
            if (q != null) {
                q.remove(o);
                if (q.isEmpty()) {
                    own(o.side).remove(o.priceTicks);
                }
            }
            byId.remove(o.orderId);
        }
    }

    private final ConcurrentHashMap<String, SymbolBook> books = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Consumer<Trade>> listeners = new ConcurrentHashMap<>();
    private final AtomicLong tradeSeq = new AtomicLong();
    private final BufferedWriter wal;
    private boolean replaying;

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        BufferedWriter writer = null;
        if (walPath != null) {
            try {
                if (walPath.getParent() != null) {
                    Files.createDirectories(walPath.getParent());
                }
                if (Files.exists(walPath)) {
                    replaying = true;
                    try {
                        for (String line : Files.readAllLines(walPath, StandardCharsets.UTF_8)) {
                            if (!line.isBlank()) {
                                replayLine(line);
                            }
                        }
                    } finally {
                        replaying = false;
                    }
                }
                writer = Files.newBufferedWriter(walPath, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        this.wal = writer;
    }

    // -----------------------------------------------------------------------
    // WAL
    // -----------------------------------------------------------------------

    private static String enc(String s) {
        return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String dec(String s) {
        return new String(Base64.getDecoder().decode(s), StandardCharsets.UTF_8);
    }

    private void wal(String... fields) {
        if (wal == null || replaying) {
            return;
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < fields.length; i++) {
            if (i > 0) {
                sb.append('\t');
            }
            sb.append(enc(fields[i]));
        }
        synchronized (wal) {
            try {
                wal.write(sb.toString());
                wal.newLine();
                wal.flush();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private void replayLine(String line) {
        String[] f = line.split("\t");
        switch (dec(f[0])) {
            case "REGISTER" -> registerSymbol(dec(f[1]));
            case "DEPOSIT" -> deposit(dec(f[1]), dec(f[2]), Long.parseLong(dec(f[3])));
            case "SUBMIT" -> submitOrder(new OrderRequest(
                    dec(f[1]), dec(f[2]), dec(f[3]), Side.valueOf(dec(f[4])),
                    OrderType.valueOf(dec(f[5])), Long.parseLong(dec(f[6])),
                    Long.parseLong(dec(f[7])), StpMode.valueOf(dec(f[8]))));
            case "CANCEL" -> cancelOrder(dec(f[1]), dec(f[2]));
            case "MODIFY" -> modifyOrder(dec(f[1]), dec(f[2]),
                    Long.parseLong(dec(f[3])), Long.parseLong(dec(f[4])));
            default -> throw new IllegalStateException("unknown WAL event: " + dec(f[0]));
        }
    }

    // -----------------------------------------------------------------------
    // Account locking helpers
    // -----------------------------------------------------------------------

    private Account account(String userId) {
        return accounts.computeIfAbsent(userId, k -> new Account());
    }

    private Balance balance(Account acc, String asset) {
        return acc.balances.computeIfAbsent(asset, k -> new Balance());
    }

    private void withAccountLocks(Collection<String> userIds, Runnable body) {
        TreeSet<String> sorted = new TreeSet<>(userIds);
        List<Account> locked = new ArrayList<>(sorted.size());
        try {
            for (String uid : sorted) {
                Account acc = account(uid);
                acc.lock.lock();
                locked.add(acc);
            }
            body.run();
        } finally {
            for (int i = locked.size() - 1; i >= 0; i--) {
                locked.get(i).lock.unlock();
            }
        }
    }

    private void adjustAvailable(String userId, String asset, long delta) {
        Balance b = balance(account(userId), asset);
        b.available += delta;
    }

    private void adjustReserved(String userId, String asset, long delta) {
        Balance b = balance(account(userId), asset);
        b.reserved += delta;
    }

    private void freeze(String userId, Side side, long priceTicks, long qty,
                        String base, String quote) {
        if (side == Side.BUY) {
            adjustReserved(userId, quote, priceTicks * qty);
            adjustAvailable(userId, quote, -priceTicks * qty);
        } else {
            adjustReserved(userId, base, qty);
            adjustAvailable(userId, base, -qty);
        }
    }

    private void unfreeze(String userId, Side side, long priceTicks, long qty,
                          String base, String quote) {
        if (qty <= 0) {
            return;
        }
        if (side == Side.BUY) {
            adjustReserved(userId, quote, -priceTicks * qty);
            adjustAvailable(userId, quote, priceTicks * qty);
        } else {
            adjustReserved(userId, base, -qty);
            adjustAvailable(userId, base, qty);
        }
    }

    private boolean hasAvailable(String userId, String asset, long amount) {
        Account acc = accounts.get(userId);
        Balance b = acc == null ? null : acc.balances.get(asset);
        return b != null && b.available >= amount;
    }

    // -----------------------------------------------------------------------
    // Public API
    // -----------------------------------------------------------------------

    public void registerSymbol(String symbol) {
        SymbolBook book = books.computeIfAbsent(symbol, SymbolBook::new);
        wal("REGISTER", book.symbol);
    }

    public void setTradeListener(String symbol, Consumer<Trade> listener) {
        if (listener == null) {
            listeners.remove(symbol);
        } else {
            listeners.put(symbol, listener);
        }
    }

    public void deposit(String userId, String asset, long amount) {
        if (amount < 0) {
            throw new IllegalArgumentException("negative deposit");
        }
        withAccountLocks(Set.of(userId), () -> {
            adjustAvailable(userId, asset, amount);
            wal("DEPOSIT", userId, asset, Long.toString(amount));
        });
    }

    public BalanceSnapshot getBalance(String userId, String asset) {
        Account acc = accounts.get(userId);
        if (acc == null) {
            return new BalanceSnapshot(0, 0);
        }
        Balance b = acc.balances.get(asset);
        return b == null ? new BalanceSnapshot(0, 0)
                : new BalanceSnapshot(b.available, b.reserved);
    }

    public OrderResult submitOrder(OrderRequest req) {
        SymbolBook book = req == null ? null : books.get(req.symbol());
        if (book == null || req.quantity() <= 0 || req.orderId() == null ||
                req.userId() == null || !validPrice(req)) {
            return rejected(req);
        }
        book.lock.lock();
        try {
            List<Trade> trades = new ArrayList<>();
            OrderResult[] result = new OrderResult[1];
            Set<String> users = new HashSet<>();
            users.add(req.userId());
            collectPotentialMakers(book, req, users);
            withAccountLocks(users, () -> {
                result[0] = submitLocked(book, req, trades, true);
            });
            if (!replaying) {
                Consumer<Trade> listener = listeners.get(req.symbol());
                if (listener != null) {
                    for (Trade t : trades) {
                        listener.accept(t);
                    }
                }
            }
            return result[0];
        } finally {
            book.lock.unlock();
        }
    }

    public boolean cancelOrder(String symbol, String orderId) {
        SymbolBook book = books.get(symbol);
        if (book == null) {
            return false;
        }
        book.lock.lock();
        try {
            RestingOrder o = book.byId.get(orderId);
            if (o == null) {
                return false;
            }
            boolean[] removed = {false};
            withAccountLocks(Set.of(o.userId), () -> {
                book.remove(o);
                unfreeze(o.userId, o.side, o.priceTicks, o.remaining, book.base, book.quote);
                wal("CANCEL", symbol, orderId);
                removed[0] = true;
            });
            return removed[0];
        } finally {
            book.lock.unlock();
        }
    }

    public OrderResult modifyOrder(String symbol, String orderId,
                                   long newPriceTicks, long newQuantity) {
        SymbolBook book = books.get(symbol);
        if (book == null || newPriceTicks <= 0 || newQuantity <= 0) {
            return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }
        book.lock.lock();
        try {
            RestingOrder old = book.byId.get(orderId);
            if (old == null) {
                return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
            }
            // Same price and reduced quantity: keep time priority, release surplus freeze.
            if (newPriceTicks == old.priceTicks && newQuantity < old.remaining) {
                long delta = old.remaining - newQuantity;
                long[] res = new long[1];
                withAccountLocks(Set.of(old.userId), () -> {
                    unfreeze(old.userId, old.side, old.priceTicks, delta, book.base, book.quote);
                    old.remaining = newQuantity;
                    wal("MODIFY", symbol, orderId, Long.toString(newPriceTicks),
                            Long.toString(newQuantity));
                    res[0] = newQuantity;
                });
                return new OrderResult(orderId, OrderStatus.OPEN, 0, res[0], List.of());
            }
            // Price change or quantity increase: lose priority, re-match from the tail.
            OrderRequest replacement = new OrderRequest(orderId, old.userId, symbol, old.side,
                    OrderType.LIMIT, newPriceTicks, newQuantity, StpMode.NONE);
            Set<String> users = new HashSet<>();
            users.add(old.userId);
            collectPotentialMakers(book, replacement, users);
            List<Trade> trades = new ArrayList<>();
            OrderResult[] result = new OrderResult[1];
            withAccountLocks(users, () -> {
                book.remove(old);
                unfreeze(old.userId, old.side, old.priceTicks, old.remaining, book.base, book.quote);
                result[0] = submitLocked(book, replacement, trades, false);
                wal("MODIFY", symbol, orderId, Long.toString(newPriceTicks),
                        Long.toString(newQuantity));
            });
            if (!replaying) {
                Consumer<Trade> listener = listeners.get(symbol);
                if (listener != null) {
                    for (Trade t : trades) {
                        listener.accept(t);
                    }
                }
            }
            return result[0];
        } finally {
            book.lock.unlock();
        }
    }

    public OrderBookSnapshot getOrderBook(String symbol, int depth) {
        SymbolBook book = books.get(symbol);
        if (book == null || depth <= 0) {
            return new OrderBookSnapshot(symbol, List.of(), List.of());
        }
        book.lock.lock();
        try {
            List<BookLevel> bids = new ArrayList<>();
            for (Map.Entry<Long, ArrayDeque<RestingOrder>> e : book.bids.entrySet()) {
                long qty = 0;
                for (RestingOrder o : e.getValue()) {
                    qty += o.remaining;
                }
                bids.add(new BookLevel(e.getKey(), qty, e.getValue().size()));
                if (bids.size() >= depth) {
                    break;
                }
            }
            List<BookLevel> asks = new ArrayList<>();
            for (Map.Entry<Long, ArrayDeque<RestingOrder>> e : book.asks.entrySet()) {
                long qty = 0;
                for (RestingOrder o : e.getValue()) {
                    qty += o.remaining;
                }
                asks.add(new BookLevel(e.getKey(), qty, e.getValue().size()));
                if (asks.size() >= depth) {
                    break;
                }
            }
            return new OrderBookSnapshot(symbol, List.copyOf(bids), List.copyOf(asks));
        } finally {
            book.lock.unlock();
        }
    }

    public String getStateDigest() {
        StringBuilder sb = new StringBuilder();
        List<String> userIds = new ArrayList<>(accounts.keySet());
        Collections.sort(userIds);
        for (String uid : userIds) {
            Account acc = accounts.get(uid);
            List<String> assets = new ArrayList<>(acc.balances.keySet());
            Collections.sort(assets);
            for (String asset : assets) {
                Balance b = acc.balances.get(asset);
                sb.append("B:").append(uid).append('|').append(asset).append('=')
                        .append(b.available).append(',').append(b.reserved).append(';');
            }
        }
        List<String> symbols = new ArrayList<>(books.keySet());
        Collections.sort(symbols);
        for (String sym : symbols) {
            SymbolBook book = books.get(sym);
            book.lock.lock();
            try {
                List<String> ids = new ArrayList<>(book.byId.keySet());
                Collections.sort(ids);
                sb.append("S:").append(sym).append('|');
                for (String id : ids) {
                    RestingOrder o = book.byId.get(id);
                    sb.append(o.orderId).append(':').append(o.userId).append(':')
                            .append(o.side).append(':').append(o.priceTicks).append(':')
                            .append(o.remaining).append(';');
                }
            } finally {
                book.lock.unlock();
            }
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(sb.toString().getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        if (wal != null) {
            synchronized (wal) {
                try {
                    wal.flush();
                    wal.close();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Core matching (book lock + relevant account locks are held)
    // -----------------------------------------------------------------------

    private static boolean validPrice(OrderRequest req) {
        return req.type() == OrderType.MARKET ? req.priceTicks() >= 0 : req.priceTicks() > 0;
    }

    private static OrderResult rejected(OrderRequest req) {
        String id = req == null ? "" : req.orderId();
        return new OrderResult(id, OrderStatus.REJECTED, 0, 0, List.of());
    }

    private static boolean crosses(Side takerSide, long takerPrice, long makerPrice,
                                   OrderType type) {
        if (type == OrderType.MARKET) {
            return true;
        }
        return takerSide == Side.BUY ? takerPrice >= makerPrice : takerPrice <= makerPrice;
    }

    private void collectPotentialMakers(SymbolBook book, OrderRequest req, Set<String> users) {
        for (Map.Entry<Long, ArrayDeque<RestingOrder>> e : book.opposite(req.side()).entrySet()) {
            if (!crosses(req.side(), req.priceTicks(), e.getKey(), req.type())) {
                break;
            }
            for (RestingOrder o : e.getValue()) {
                users.add(o.userId);
            }
        }
    }

    private OrderResult submitLocked(SymbolBook book, OrderRequest req,
                                     List<Trade> trades, boolean logSubmit) {
        String base = book.base;
        String quote = book.quote;
        OrderType type = req.type();
        long qty = req.quantity();

        if (type == OrderType.FOK && simulateFill(book, req) < qty) {
            return rejected(req);
        }
        if (type == OrderType.POST_ONLY && hasCrossing(book, req)) {
            return rejected(req);
        }
        boolean marketBuy = type == OrderType.MARKET && req.side() == Side.BUY;
        if (marketBuy) {
            long[] stats = marketBuyStats(book, req);
            if (stats[0] == 0) {
                return new OrderResult(req.orderId(), OrderStatus.CANCELED, 0, 0, List.of());
            }
            if (!hasAvailable(req.userId(), quote, stats[1])) {
                return rejected(req);
            }
        } else {
            long need = req.side() == Side.BUY ? safeMul(req.priceTicks(), qty) : qty;
            String asset = req.side() == Side.BUY ? quote : base;
            if (!hasAvailable(req.userId(), asset, need)) {
                return rejected(req);
            }
            freeze(req.userId(), req.side(), req.priceTicks(), qty, base, quote);
        }

        long remaining = qty;
        boolean stpCancelNewest = false;
        NavigableMap<Long, ArrayDeque<RestingOrder>> opp = book.opposite(req.side());
        Iterator<Map.Entry<Long, ArrayDeque<RestingOrder>>> levelIt = opp.entrySet().iterator();
        outer:
        while (levelIt.hasNext() && remaining > 0) {
            Map.Entry<Long, ArrayDeque<RestingOrder>> level = levelIt.next();
            long makerPrice = level.getKey();
            if (!crosses(req.side(), req.priceTicks(), makerPrice, type)) {
                break;
            }
            ArrayDeque<RestingOrder> queue = level.getValue();
            Iterator<RestingOrder> it = queue.iterator();
            while (it.hasNext() && remaining > 0) {
                RestingOrder maker = it.next();
                if (req.stpMode() != StpMode.NONE && maker.userId.equals(req.userId())) {
                    if (req.stpMode() == StpMode.CANCEL_NEWEST) {
                        stpCancelNewest = true;
                        break outer;
                    }
                    it.remove();
                    book.byId.remove(maker.orderId);
                    unfreeze(maker.userId, maker.side, maker.priceTicks,
                            maker.remaining, base, quote);
                    continue;
                }
                long fill = Math.min(remaining, maker.remaining);
                settle(req, maker, makerPrice, fill, base, quote, marketBuy);
                maker.remaining -= fill;
                remaining -= fill;
                String buyOrd = req.side() == Side.BUY ? req.orderId() : maker.orderId;
                String sellOrd = req.side() == Side.SELL ? req.orderId() : maker.orderId;
                String buyer = req.side() == Side.BUY ? req.userId() : maker.userId;
                String seller = req.side() == Side.SELL ? req.userId() : maker.userId;
                trades.add(new Trade("tr-" + tradeSeq.incrementAndGet(), book.symbol,
                        buyOrd, sellOrd, buyer, seller, makerPrice, fill));
                if (maker.remaining == 0) {
                    it.remove();
                    book.byId.remove(maker.orderId);
                }
            }
            if (queue.isEmpty()) {
                levelIt.remove();
            }
        }

        long filled = qty - remaining;
        boolean restOpen = (type == OrderType.LIMIT || type == OrderType.POST_ONLY)
                && !stpCancelNewest && remaining > 0;
        if (restOpen) {
            book.add(new RestingOrder(req.orderId(), req.userId(), req.side(),
                    req.priceTicks(), remaining));
        } else if (remaining > 0 && !marketBuy) {
            unfreeze(req.userId(), req.side(), req.priceTicks(), remaining, base, quote);
        }
        if (logSubmit) {
            wal("SUBMIT", req.orderId(), req.userId(), req.symbol(), req.side().name(),
                    req.type().name(), Long.toString(req.priceTicks()),
                    Long.toString(req.quantity()), req.stpMode().name());
        }

        OrderStatus status;
        if (stpCancelNewest || type == OrderType.IOC || type == OrderType.MARKET) {
            status = remaining == 0 ? OrderStatus.FILLED
                    : (filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED);
        } else if (restOpen) {
            status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
        } else {
            status = filled == qty ? OrderStatus.FILLED : OrderStatus.PARTIAL;
        }
        return new OrderResult(req.orderId(), status, filled,
                restOpen ? remaining : 0, List.copyOf(trades));
    }

    private static long safeMul(long a, long b) {
        try {
            return Math.multiplyExact(a, b);
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    private boolean hasCrossing(SymbolBook book, OrderRequest req) {
        Map.Entry<Long, ArrayDeque<RestingOrder>> best = book.opposite(req.side()).firstEntry();
        if (best == null || best.getValue().isEmpty()) {
            return false;
        }
        return crosses(req.side(), req.priceTicks(), best.getKey(), req.type());
    }

    /** Returns {fillableQuantity, totalQuoteCost} for a market buy over current asks. */
    private long[] marketBuyStats(SymbolBook book, OrderRequest req) {
        long rem = req.quantity();
        long cost = 0;
        long fillable = 0;
        try {
            for (Map.Entry<Long, ArrayDeque<RestingOrder>> e : book.asks.entrySet()) {
                for (RestingOrder maker : e.getValue()) {
                    if (req.stpMode() != StpMode.NONE && maker.userId.equals(req.userId())) {
                        if (req.stpMode() == StpMode.CANCEL_NEWEST) {
                            return new long[]{fillable, cost};
                        }
                        continue;
                    }
                    long fill = Math.min(rem, maker.remaining);
                    cost = Math.addExact(cost, Math.multiplyExact(e.getKey(), fill));
                    fillable += fill;
                    rem -= fill;
                    if (rem == 0) {
                        return new long[]{fillable, cost};
                    }
                }
            }
        } catch (ArithmeticException e) {
            return new long[]{0, Long.MAX_VALUE};
        }
        return new long[]{fillable, cost};
    }

    private long simulateFill(SymbolBook book, OrderRequest req) {
        long rem = req.quantity();
        for (Map.Entry<Long, ArrayDeque<RestingOrder>> e : book.opposite(req.side()).entrySet()) {
            if (!crosses(req.side(), req.priceTicks(), e.getKey(), req.type())) {
                break;
            }
            for (RestingOrder maker : e.getValue()) {
                if (req.stpMode() != StpMode.NONE && maker.userId.equals(req.userId())) {
                    if (req.stpMode() == StpMode.CANCEL_NEWEST) {
                        return req.quantity() - rem;
                    }
                    continue;
                }
                rem -= Math.min(rem, maker.remaining);
                if (rem == 0) {
                    return req.quantity();
                }
            }
        }
        return req.quantity() - rem;
    }

    /**
     * Transfer funds for one fill. Maker price is always the execution price.
     * Any buy-side price improvement is immediately refunded from reserved to available.
     */
    private void settle(OrderRequest taker, RestingOrder maker, long price, long fill,
                        String base, String quote, boolean marketBuy) {
        String buyer = taker.side() == Side.BUY ? taker.userId() : maker.userId;
        String seller = taker.side() == Side.SELL ? taker.userId() : maker.userId;
        long cost = price * fill;
        if (taker.side() == Side.BUY) {
            if (marketBuy) {
                adjustAvailable(buyer, quote, -cost);
            } else {
                adjustReserved(buyer, quote, -taker.priceTicks() * fill);
                adjustAvailable(buyer, quote, (taker.priceTicks() - price) * fill);
            }
        } else {
            adjustReserved(buyer, quote, -maker.priceTicks * fill);
            adjustAvailable(buyer, quote, (maker.priceTicks - price) * fill);
        }
        adjustAvailable(buyer, base, fill);
        adjustReserved(seller, base, -fill);
        adjustAvailable(seller, quote, cost);
    }
}
