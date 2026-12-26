package exchange;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Per-symbol locked limit-order book with per-user account locks and a
 * deterministic command WAL.
 */
public class MatchingEngine implements AutoCloseable {
    private static final class RestingOrder {
        final String orderId;
        final String userId;
        final Side side;
        final long priceTicks;
        final long initialQuantity;
        long remaining;
        long filledQuantity;
        final long sequence;

        RestingOrder(String orderId, String userId, Side side, long priceTicks,
                     long initialQuantity, long remaining, long sequence) {
            this.orderId = orderId;
            this.userId = userId;
            this.side = side;
            this.priceTicks = priceTicks;
            this.initialQuantity = initialQuantity;
            this.remaining = remaining;
            this.filledQuantity = initialQuantity - remaining;
            this.sequence = sequence;
        }
    }

    private static final class PriceLevel {
        final java.util.ArrayDeque<RestingOrder> orders = new java.util.ArrayDeque<>();
        long totalQuantity;
    }

    private static final class OrderBook {
        final ReentrantLock lock = new ReentrantLock(true);
        final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Comparator.reverseOrder());
        final TreeMap<Long, PriceLevel> asks = new TreeMap<>();
        final Map<String, RestingOrder> index = new HashMap<>();
    }

    private static final class UserAccount {
        final ReentrantLock lock = new ReentrantLock(true);
        final Map<String, long[]> balances = new HashMap<>();

        long[] balance(String asset) {
            return balances.computeIfAbsent(asset, ignored -> new long[2]);
        }
    }

    private record SubmitContext(Set<String> users, long marketQuoteCost, boolean fillable) {}

    private final Map<String, OrderBook> books = new ConcurrentHashMap<>();
    private final Map<String, UserAccount> accounts = new ConcurrentHashMap<>();
    private final Map<String, Consumer<Trade>> listeners = new ConcurrentHashMap<>();
    private final AtomicLong tradeSeq = new AtomicLong();
    private final AtomicLong orderSeq = new AtomicLong();

    private final Path walPath;
    private final Object walLock = new Object();
    private BufferedWriter walWriter;
    private boolean replay;
    private volatile boolean closed;

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        this.walPath = walPath;
        if (walPath != null) {
            try {
                Path parent = walPath.toAbsolutePath().getParent();
                if (parent != null) {
                    Files.createDirectories(parent);
                }
                if (Files.exists(walPath)) {
                    replayWAL();
                }
                walWriter = Files.newBufferedWriter(
                        walPath, StandardCharsets.UTF_8,
                        java.nio.file.StandardOpenOption.CREATE,
                        java.nio.file.StandardOpenOption.APPEND);
            } catch (Exception e) {
                throw new IllegalStateException("failed to initialize WAL: " + walPath, e);
            }
        }
    }

    public void registerSymbol(String symbol) {
        if (symbol == null || symbol.isBlank() || !symbol.contains("-")) {
            throw new IllegalArgumentException("invalid symbol");
        }
        books.computeIfAbsent(symbol, ignored -> new OrderBook());
        appendWAL("R", symbol);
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
            throw new IllegalArgumentException("deposit amount must be non-negative");
        }
        UserAccount account = account(userId);
        account.lock.lock();
        try {
            account.balance(asset)[0] = Math.addExact(account.balance(asset)[0], amount);
            appendWAL("D", userId, asset, Long.toString(amount));
        } finally {
            account.lock.unlock();
        }
    }

    public BalanceSnapshot getBalance(String userId, String asset) {
        UserAccount account = accounts.get(userId);
        if (account == null) {
            return new BalanceSnapshot(0, 0);
        }
        account.lock.lock();
        try {
            long[] value = account.balances.get(asset);
            return value == null ? new BalanceSnapshot(0, 0) : new BalanceSnapshot(value[0], value[1]);
        } finally {
            account.lock.unlock();
        }
    }

    public OrderResult submitOrder(OrderRequest request) {
        validateRequest(request);
        OrderBook book = books.computeIfAbsent(request.symbol(), ignored -> new OrderBook());
        book.lock.lock();
        List<Trade> trades;
        OrderResult result;
        try {
            if (request.type() == OrderType.POST_ONLY && crossesBest(book, request)) {
                return rejected(request, 0, request.quantity(), List.of());
            }
            if (request.type() == OrderType.FOK
                    && fillableQuantity(book, request) < request.quantity()) {
                return rejected(request, 0, request.quantity(), List.of());
            }

            SubmitContext context = buildSubmitContext(book, request);
            List<UserAccount> locked = lockUsers(context.users());
            try {
                long requiredQuote = request.side() == Side.BUY
                        ? (request.type() == OrderType.MARKET
                            ? context.marketQuoteCost()
                            : Math.multiplyExact(request.priceTicks(), request.quantity()))
                        : 0L;
                long requiredBase = request.side() == Side.SELL ? request.quantity() : 0L;
                if (!hasAvailable(request.userId(), quoteAsset(request.symbol()), requiredQuote)
                        || !hasAvailable(request.userId(), baseAsset(request.symbol()), requiredBase)) {
                    return rejected(request, 0, request.quantity(), List.of());
                }

                appendSubmit(request);
                trades = new ArrayList<>();
                result = executeSubmit(book, request, trades, true);
            } finally {
                unlockUsers(locked);
            }
        } finally {
            book.lock.unlock();
        }

        notifyTrades(request.symbol(), trades);
        return result;
    }

    public boolean cancelOrder(String symbol, String orderId) {
        OrderBook book = books.get(symbol);
        if (book == null) {
            return false;
        }
        book.lock.lock();
        try {
            RestingOrder order = book.index.get(orderId);
            if (order == null) {
                return false;
            }
            UserAccount owner = account(order.userId);
            owner.lock.lock();
            try {
                appendWAL("C", symbol, orderId);
                removeOrder(book, order);
                releaseFreeze(order, order.remaining, baseAsset(symbol), quoteAsset(symbol));
                return true;
            } finally {
                owner.lock.unlock();
            }
        } finally {
            book.lock.unlock();
        }
    }

    public OrderResult modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        if (newQuantity <= 0 || newPriceTicks <= 0) {
            return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }
        OrderBook book = books.get(symbol);
        if (book == null) {
            return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }

        book.lock.lock();
        List<Trade> trades = new ArrayList<>();
        try {
            RestingOrder old = book.index.get(orderId);
            if (old == null) {
                return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
            }

            boolean decreaseOnly = newPriceTicks == old.priceTicks && newQuantity < old.remaining;
            if (decreaseOnly) {
                UserAccount owner = account(old.userId);
                owner.lock.lock();
                try {
                    long delta = old.remaining - newQuantity;
                    appendWAL("M", symbol, orderId, Long.toString(newPriceTicks), Long.toString(newQuantity));
                    releaseFreeze(old, delta, baseAsset(symbol), quoteAsset(symbol));
                    PriceLevel level = levelOf(book, old.side, old.priceTicks);
                    level.totalQuantity -= delta;
                    old.remaining = newQuantity;
                    return modifyResult(old, trades);
                } finally {
                    owner.lock.unlock();
                }
            }

            OrderRequest replacement = new OrderRequest(
                    old.orderId, old.userId, symbol, old.side, OrderType.LIMIT,
                    newPriceTicks, newQuantity, StpMode.NONE);
            SubmitContext context = buildSubmitContext(book, replacement);
            List<UserAccount> locked = lockUsers(context.users());
            try {
                old = book.index.get(orderId);
                if (old == null) {
                    return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
                }
                String asset = old.side == Side.BUY ? quoteAsset(symbol) : baseAsset(symbol);
                long oldFreeze = old.side == Side.BUY
                        ? Math.multiplyExact(old.priceTicks, old.remaining)
                        : old.remaining;
                long newNeed = old.side == Side.BUY
                        ? Math.multiplyExact(newPriceTicks, newQuantity)
                        : newQuantity;
                long[] ownerBalance = balance(old.userId, asset);
                long spendable = ownerBalance[0] + oldFreeze;
                if (spendable < newNeed) {
                    return new OrderResult(orderId, OrderStatus.REJECTED,
                            old.filledQuantity, old.remaining, List.of());
                }

                appendWAL("M", symbol, orderId, Long.toString(newPriceTicks), Long.toString(newQuantity));
                removeOrder(book, old);
                releaseFreeze(old, old.remaining, baseAsset(symbol), quoteAsset(symbol));
                return executeSubmit(book, replacement, trades, true);
            } finally {
                unlockUsers(locked);
            }
        } finally {
            book.lock.unlock();
        }
    }

    public OrderBookSnapshot getOrderBook(String symbol, int depth) {
        OrderBook book = books.get(symbol);
        if (book == null) {
            return new OrderBookSnapshot(symbol, List.of(), List.of());
        }
        book.lock.lock();
        try {
            int limit = depth <= 0 ? Integer.MAX_VALUE : depth;
            List<BookLevel> bids = new ArrayList<>();
            for (Map.Entry<Long, PriceLevel> entry : book.bids.entrySet()) {
                if (bids.size() >= limit) {
                    break;
                }
                PriceLevel level = entry.getValue();
                bids.add(new BookLevel(entry.getKey(), level.totalQuantity, level.orders.size()));
            }
            List<BookLevel> asks = new ArrayList<>();
            for (Map.Entry<Long, PriceLevel> entry : book.asks.entrySet()) {
                if (asks.size() >= limit) {
                    break;
                }
                PriceLevel level = entry.getValue();
                asks.add(new BookLevel(entry.getKey(), level.totalQuantity, level.orders.size()));
            }
            return new OrderBookSnapshot(symbol, List.copyOf(bids), List.copyOf(asks));
        } finally {
            book.lock.unlock();
        }
    }

    public String getStateDigest() {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            List<String> symbols = new ArrayList<>(books.keySet());
            Collections.sort(symbols);
            for (String symbol : symbols) {
                OrderBook book = books.get(symbol);
                book.lock.lock();
                try {
                    digest.update(("S|" + symbol + "\n").getBytes(StandardCharsets.UTF_8));
                    appendLevelDigest(digest, "B", book.bids);
                    appendLevelDigest(digest, "A", book.asks);
                    List<String> orderIds = new ArrayList<>(book.index.keySet());
                    Collections.sort(orderIds);
                    for (String id : orderIds) {
                        RestingOrder o = book.index.get(id);
                        digest.update((String.join("|", "O", id, o.userId, o.side.name(),
                                Long.toString(o.priceTicks), Long.toString(o.remaining),
                                Long.toString(o.filledQuantity), Long.toString(o.sequence)) + "\n")
                                .getBytes(StandardCharsets.UTF_8));
                    }
                } finally {
                    book.lock.unlock();
                }
            }

            List<String> userIds = new ArrayList<>(accounts.keySet());
            Collections.sort(userIds);
            for (String userId : userIds) {
                UserAccount account = accounts.get(userId);
                account.lock.lock();
                try {
                    List<String> assets = new ArrayList<>(account.balances.keySet());
                    Collections.sort(assets);
                    for (String asset : assets) {
                        long[] value = account.balances.get(asset);
                        digest.update((String.join("|", "U", userId, asset,
                                Long.toString(value[0]), Long.toString(value[1])) + "\n")
                                .getBytes(StandardCharsets.UTF_8));
                    }
                } finally {
                    account.lock.unlock();
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (Exception e) {
            throw new IllegalStateException("digest failure", e);
        }
    }

    @Override
    public void close() {
        closed = true;
        synchronized (walLock) {
            if (walWriter != null) {
                try {
                    walWriter.flush();
                    walWriter.close();
                } catch (Exception ignored) {
                    // Close is best-effort; committed state is already flushed.
                }
                walWriter = null;
            }
        }
    }

    private void notifyTrades(String symbol, List<Trade> trades) {
        if (trades.isEmpty()) {
            return;
        }
        Consumer<Trade> listener = listeners.get(symbol);
        if (listener == null) {
            return;
        }
        for (Trade trade : trades) {
            try {
                listener.accept(trade);
            } catch (RuntimeException ignored) {
                // A faulty/slow consumer must not corrupt committed matching state.
            }
        }
    }

    private void validateRequest(OrderRequest request) {
        if (request == null || request.orderId() == null || request.userId() == null
                || request.symbol() == null || request.side() == null || request.type() == null
                || request.stpMode() == null || request.quantity() <= 0) {
            throw new IllegalArgumentException("invalid order request");
        }
        String[] parts = splitSymbol(request.symbol());
        if (request.type() != OrderType.MARKET && request.priceTicks() <= 0) {
            throw new IllegalArgumentException("limit price must be positive");
        }
        if (parts[0].equals(parts[1])) {
            throw new IllegalArgumentException("base and quote assets must differ");
        }
    }

    private String baseAsset(String symbol) {
        return splitSymbol(symbol)[0];
    }

    private String quoteAsset(String symbol) {
        return splitSymbol(symbol)[1];
    }

    private String[] splitSymbol(String symbol) {
        String[] parts = symbol.split("-");
        if (parts.length != 2 || parts[0].isBlank() || parts[1].isBlank()) {
            throw new IllegalArgumentException("symbol must be BASE-QUOTE");
        }
        return parts;
    }

    private UserAccount account(String userId) {
        return accounts.computeIfAbsent(userId, ignored -> new UserAccount());
    }

    private long[] balance(String userId, String asset) {
        return account(userId).balance(asset);
    }

    private boolean hasAvailable(String userId, String asset, long required) {
        if (required <= 0) {
            return true;
        }
        UserAccount account = account(userId);
        long[] value = account.balances.get(asset);
        return value != null && value[0] >= required;
    }

    private List<UserAccount> lockUsers(Set<String> userIds) {
        List<String> sorted = new ArrayList<>(userIds);
        Collections.sort(sorted);
        List<UserAccount> locked = new ArrayList<>(sorted.size());
        for (String userId : sorted) {
            UserAccount account = account(userId);
            account.lock.lock();
            locked.add(account);
        }
        return locked;
    }

    private void unlockUsers(List<UserAccount> locked) {
        for (int i = locked.size() - 1; i >= 0; i--) {
            locked.get(i).lock.unlock();
        }
    }

    private SubmitContext buildSubmitContext(OrderBook book, OrderRequest request) {
        Set<String> users = new java.util.HashSet<>();
        users.add(request.userId());
        long marketCost = 0;
        long remaining = request.quantity();
        boolean fillable = true;

        for (Map.Entry<Long, PriceLevel> entry : oppositeLevels(book, request.side()).entrySet()) {
            if (remaining <= 0 || !crosses(request, entry.getKey())) {
                break;
            }
            for (RestingOrder maker : entry.getValue().orders) {
                if (remaining <= 0 || !crosses(request, maker.priceTicks)) {
                    break;
                }
                users.add(maker.userId);
                if (request.stpMode() != StpMode.NONE
                        && request.userId().equals(maker.userId)) {
                    if (request.stpMode() == StpMode.CANCEL_NEWEST) {
                        remaining = 0;
                        break;
                    }
                    continue;
                }
                long fill = Math.min(remaining, maker.remaining);
                if (request.type() == OrderType.MARKET && request.side() == Side.BUY) {
                    marketCost = Math.addExact(marketCost, Math.multiplyExact(maker.priceTicks, fill));
                }
                remaining -= fill;
            }
        }
        if (request.type() == OrderType.FOK && remaining > 0) {
            fillable = false;
        }
        return new SubmitContext(users, marketCost, fillable);
    }

    private long fillableQuantity(OrderBook book, OrderRequest request) {
        long remaining = request.quantity();
        for (PriceLevel level : oppositeLevels(book, request.side()).values()) {
            for (RestingOrder maker : level.orders) {
                if (!crosses(request, maker.priceTicks) || remaining <= 0) {
                    return request.quantity() - remaining;
                }
                if (request.userId().equals(maker.userId)) {
                    if (request.stpMode() == StpMode.CANCEL_NEWEST) {
                        return request.quantity() - remaining;
                    }
                    if (request.stpMode() == StpMode.CANCEL_OLDEST) {
                        continue;
                    }
                }
                remaining -= Math.min(remaining, maker.remaining);
            }
        }
        return request.quantity() - remaining;
    }

    private boolean crossesBest(OrderBook book, OrderRequest request) {
        TreeMap<Long, PriceLevel> levels = oppositeLevels(book, request.side());
        Map.Entry<Long, PriceLevel> best = levels.firstEntry();
        return best != null && crosses(request, best.getKey());
    }

    private boolean crosses(OrderRequest request, long makerPrice) {
        if (request.type() == OrderType.MARKET) {
            return true;
        }
        return request.side() == Side.BUY
                ? request.priceTicks() >= makerPrice
                : request.priceTicks() <= makerPrice;
    }

    private TreeMap<Long, PriceLevel> oppositeLevels(OrderBook book, Side side) {
        return side == Side.BUY ? book.asks : book.bids;
    }

    private OrderResult executeSubmit(OrderBook book, OrderRequest request,
                                      List<Trade> trades, boolean mutate) {
        long takerRemaining = request.quantity();
        long filled = 0;
        boolean canceledByStpNewest = false;
        String base = baseAsset(request.symbol());
        String quote = quoteAsset(request.symbol());

        if (request.side() == Side.BUY && request.type() != OrderType.MARKET) {
            freeze(request.userId(), quoteAsset(request.symbol()),
                    Math.multiplyExact(request.priceTicks(), request.quantity()));
        } else if (request.side() == Side.SELL) {
            freeze(request.userId(), baseAsset(request.symbol()), request.quantity());
        }

        TreeMap<Long, PriceLevel> opposite = oppositeLevels(book, request.side());
        while (takerRemaining > 0) {
            Map.Entry<Long, PriceLevel> bestEntry = opposite.firstEntry();
            if (bestEntry == null || !crosses(request, bestEntry.getKey())) {
                break;
            }
            PriceLevel level = bestEntry.getValue();
            RestingOrder maker = level.orders.peekFirst();
            if (maker == null) {
                opposite.pollFirstEntry();
                continue;
            }
            if (!crosses(request, maker.priceTicks)) {
                break;
            }

            if (request.stpMode() != StpMode.NONE
                    && request.userId().equals(maker.userId)) {
                if (request.stpMode() == StpMode.CANCEL_NEWEST) {
                    canceledByStpNewest = true;
                    break;
                }
                if (request.stpMode() == StpMode.CANCEL_OLDEST) {
                    removeMakerFromLevel(book, maker, level);
                    releaseFreeze(maker, maker.remaining, base, quote);
                    continue;
                }
            }

            long fill = Math.min(takerRemaining, maker.remaining);
            long tradePrice = maker.priceTicks;
            settleTrade(request, maker, fill, tradePrice);

            maker.remaining -= fill;
            maker.filledQuantity += fill;
            level.totalQuantity -= fill;
            takerRemaining -= fill;
            filled += fill;

            String buyOrderId = request.side() == Side.BUY ? request.orderId() : maker.orderId;
            String sellOrderId = request.side() == Side.SELL ? request.orderId() : maker.orderId;
            String buyerId = request.side() == Side.BUY ? request.userId() : maker.userId;
            String sellerId = request.side() == Side.SELL ? request.userId() : maker.userId;
            long tradeId = tradeSeq.incrementAndGet();
            trades.add(new Trade(
                    "trade-" + tradeId, request.symbol(), buyOrderId, sellOrderId,
                    buyerId, sellerId, tradePrice, fill));

            if (maker.remaining == 0) {
                level.orders.pollFirst();
                book.index.remove(maker.orderId);
                if (level.orders.isEmpty()) {
                    opposite.remove(maker.priceTicks);
                }
            }
        }

        OrderStatus status;
        boolean rests = false;
        if (takerRemaining == 0) {
            status = OrderStatus.FILLED;
        } else if (canceledByStpNewest) {
            releaseUnfilledFreeze(request, takerRemaining);
            status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED;
        } else if (request.type() == OrderType.IOC || request.type() == OrderType.MARKET) {
            releaseUnfilledFreeze(request, takerRemaining);
            status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED;
        } else if (request.type() == OrderType.FOK) {
            // Pre-check guarantees this cannot happen without mutation.
            throw new IllegalStateException("FOK order was not fully fillable");
        } else {
            // The remaining quantity stays reserved while the order rests.
            RestingOrder resting = new RestingOrder(
                    request.orderId(), request.userId(), request.side(),
                    request.priceTicks(), request.quantity(), takerRemaining,
                    orderSeq.incrementAndGet());
            addResting(book, resting);
            rests = true;
            status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
        }

        return new OrderResult(request.orderId(), status, filled, takerRemaining, List.copyOf(trades));
    }

    private void settleTrade(OrderRequest taker, RestingOrder maker, long fill, long price) {
        String base = baseAsset(taker.symbol());
        String quote = quoteAsset(taker.symbol());
        if (taker.side() == Side.BUY) {
            // Taker buy: quote was frozen at taker price; actual maker price is lower.
            long actualCost = Math.multiplyExact(price, fill);
            if (taker.type() == OrderType.MARKET) {
                debitAvailable(taker.userId(), quote, actualCost);
            } else {
                long takerMax = Math.multiplyExact(taker.priceTicks(), fill);
                long improvement = takerMax - actualCost;
                debitReserved(taker.userId(), quote, takerMax);
                if (improvement > 0) {
                    creditAvailable(taker.userId(), quote, improvement);
                }
            }
            creditAvailable(maker.userId, quote, actualCost);
            debitReserved(maker.userId, base, fill);
            creditAvailable(taker.userId(), base, fill);
        } else {
            // Taker sell; maker is the resting buyer whose quote is reserved at maker price.
            long proceeds = Math.multiplyExact(price, fill);
            debitReserved(taker.userId(), base, fill);
            creditAvailable(taker.userId(), quote, proceeds);
            debitReserved(maker.userId, quote, proceeds);
            creditAvailable(maker.userId, base, fill);
        }
    }

    private void releaseUnfilledFreeze(OrderRequest request, long remaining) {
        if (remaining <= 0 || request.type() == OrderType.MARKET) {
            return;
        }
        if (request.side() == Side.BUY) {
            release(request.userId(), quoteAsset(request.symbol()),
                    Math.multiplyExact(request.priceTicks(), remaining));
        } else {
            release(request.userId(), baseAsset(request.symbol()), remaining);
        }
    }

    private void freeze(String userId, String asset, long amount) {
        if (amount <= 0) {
            return;
        }
        long[] value = balance(userId, asset);
        if (value[0] < amount) {
            throw new IllegalStateException("insufficient available balance");
        }
        value[0] -= amount;
        value[1] += amount;
    }

    private void release(String userId, String asset, long amount) {
        if (amount <= 0) {
            return;
        }
        long[] value = balance(userId, asset);
        value[1] -= amount;
        value[0] += amount;
        if (value[1] < 0 || value[0] < 0) {
            throw new IllegalStateException("negative balance during release");
        }
    }

    private void debitReserved(String userId, String asset, long amount) {
        if (amount <= 0) {
            return;
        }
        long[] value = balance(userId, asset);
        value[1] -= amount;
        if (value[1] < 0) {
            throw new IllegalStateException("reserved balance underflow");
        }
    }

    private void creditAvailable(String userId, String asset, long amount) {
        if (amount <= 0) {
            return;
        }
        balance(userId, asset)[0] += amount;
    }

    private void debitAvailable(String userId, String asset, long amount) {
        if (amount <= 0) {
            return;
        }
        long[] value = balance(userId, asset);
        value[0] -= amount;
        if (value[0] < 0) {
            throw new IllegalStateException("available balance underflow");
        }
    }

    private void releaseFreeze(RestingOrder order, long quantity, String base, String quote) {
        if (quantity <= 0) {
            return;
        }
        if (order.side == Side.BUY) {
            release(order.userId, quote, Math.multiplyExact(order.priceTicks, quantity));
        } else {
            release(order.userId, base, quantity);
        }
    }

    private PriceLevel levelOf(OrderBook book, Side side, long price) {
        TreeMap<Long, PriceLevel> levels = side == Side.BUY ? book.bids : book.asks;
        return levels.computeIfAbsent(price, ignored -> new PriceLevel());
    }

    private void addResting(OrderBook book, RestingOrder order) {
        PriceLevel level = levelOf(book, order.side, order.priceTicks);
        level.orders.addLast(order);
        level.totalQuantity += order.remaining;
        book.index.put(order.orderId, order);
    }

    private void removeOrder(OrderBook book, RestingOrder order) {
        PriceLevel level = levelOf(book, order.side, order.priceTicks);
        removeMakerFromLevel(book, order, level);
    }

    private void removeMakerFromLevel(OrderBook book, RestingOrder order, PriceLevel level) {
        level.orders.remove(order);
        level.totalQuantity -= order.remaining;
        book.index.remove(order.orderId);
        if (level.orders.isEmpty()) {
            (order.side == Side.BUY ? book.bids : book.asks).remove(order.priceTicks);
        }
    }

    private OrderResult modifyResult(RestingOrder order, List<Trade> trades) {
        OrderStatus status = order.filledQuantity > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
        return new OrderResult(order.orderId, status, order.filledQuantity,
                order.remaining, List.copyOf(trades));
    }

    private OrderResult rejected(OrderRequest request, long filled, long remaining, List<Trade> trades) {
        return new OrderResult(request.orderId(), OrderStatus.REJECTED,
                filled, remaining, List.copyOf(trades));
    }

    private void appendLevelDigest(MessageDigest digest, String prefix,
                                   TreeMap<Long, PriceLevel> levels) {
        for (Map.Entry<Long, PriceLevel> entry : levels.entrySet()) {
            digest.update((String.join("|", prefix, Long.toString(entry.getKey()),
                    Long.toString(entry.getValue().totalQuantity),
                    Integer.toString(entry.getValue().orders.size())) + "\n")
                    .getBytes(StandardCharsets.UTF_8));
        }
    }

    private void appendSubmit(OrderRequest request) {
        appendWAL("S", request.orderId(), request.userId(), request.symbol(),
                request.side().name(), request.type().name(),
                Long.toString(request.priceTicks()), Long.toString(request.quantity()),
                request.stpMode().name());
    }

    private void appendWAL(String... tokens) {
        if (replay || walPath == null) {
            return;
        }
        String[] encoded = new String[tokens.length + 1];
        encoded[0] = "V1";
        for (int i = 0; i < tokens.length; i++) {
            encoded[i + 1] = Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(tokens[i].getBytes(StandardCharsets.UTF_8));
        }
        String line = String.join("|", encoded);
        synchronized (walLock) {
            if (walWriter == null) {
                if (closed) {
                    return;
                }
                throw new IllegalStateException("WAL writer is closed");
            }
            try {
                walWriter.write(line);
                walWriter.newLine();
                walWriter.flush();
            } catch (Exception e) {
                throw new IllegalStateException("failed to append WAL", e);
            }
        }
    }

    private void replayWAL() throws Exception {
        replay = true;
        try (BufferedReader reader = Files.newBufferedReader(walPath, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                String[] parts = line.split("\\|", -1);
                if (!"V1".equals(parts[0])) {
                    continue;
                }
                String[] decoded = new String[parts.length - 1];
                for (int i = 1; i < parts.length; i++) {
                    decoded[i - 1] = new String(
                            Base64.getUrlDecoder().decode(parts[i]), StandardCharsets.UTF_8);
                }
                dispatchWAL(decoded);
            }
        } finally {
            replay = false;
        }
    }

    private void dispatchWAL(String[] a) {
        switch (a[0]) {
            case "R" -> registerSymbol(a[1]);
            case "D" -> {
                UserAccount account = account(a[1]);
                account.lock.lock();
                try {
                    account.balance(a[2])[0] += Long.parseLong(a[3]);
                } finally {
                    account.lock.unlock();
                }
            }
            case "S" -> {
                OrderRequest request = new OrderRequest(
                        a[1], a[2], a[3], Side.valueOf(a[4]), OrderType.valueOf(a[5]),
                        Long.parseLong(a[6]), Long.parseLong(a[7]), StpMode.valueOf(a[8]));
                OrderBook book = books.computeIfAbsent(request.symbol(), ignored -> new OrderBook());
                book.lock.lock();
                try {
                    SubmitContext context = buildSubmitContext(book, request);
                    List<UserAccount> locked = lockUsers(context.users());
                    try {
                        executeSubmit(book, request, new ArrayList<>(), false);
                    } finally {
                        unlockUsers(locked);
                    }
                } finally {
                    book.lock.unlock();
                }
            }
            case "C" -> {
                OrderBook book = books.get(a[1]);
                if (book == null) {
                    return;
                }
                book.lock.lock();
                try {
                    RestingOrder order = book.index.get(a[2]);
                    if (order != null) {
                        UserAccount owner = account(order.userId);
                        owner.lock.lock();
                        try {
                            removeOrder(book, order);
                            releaseFreeze(order, order.remaining,
                                    baseAsset(a[1]), quoteAsset(a[1]));
                        } finally {
                            owner.lock.unlock();
                        }
                    }
                } finally {
                    book.lock.unlock();
                }
            }
            case "M" -> {
                OrderBook book = books.get(a[1]);
                if (book == null) {
                    return;
                }
                book.lock.lock();
                try {
                    RestingOrder old = book.index.get(a[2]);
                    if (old == null) {
                        return;
                    }
                    long newPrice = Long.parseLong(a[3]);
                    long newQty = Long.parseLong(a[4]);
                    UserAccount owner = account(old.userId);
                    owner.lock.lock();
                    try {
                        if (newPrice == old.priceTicks && newQty < old.remaining) {
                            long delta = old.remaining - newQty;
                            releaseFreeze(old, delta, baseAsset(a[1]), quoteAsset(a[1]));
                            PriceLevel level = levelOf(book, old.side, old.priceTicks);
                            level.totalQuantity -= delta;
                            old.remaining = newQty;
                        } else {
                            removeOrder(book, old);
                            releaseFreeze(old, old.remaining, baseAsset(a[1]), quoteAsset(a[1]));
                            OrderRequest replacement = new OrderRequest(
                                    old.orderId, old.userId, a[1], old.side, OrderType.LIMIT,
                                    newPrice, newQty, StpMode.NONE);
                            executeSubmit(book, replacement, new ArrayList<>(), false);
                        }
                    } finally {
                        owner.lock.unlock();
                    }
                } finally {
                    book.lock.unlock();
                }
            }
            default -> {
                // Ignore future/unknown records for forward compatibility.
            }
        }
    }
}
