package exchange;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.zip.CRC32;

/**
 * Fine-grained concurrent price-time priority limit order book matching engine
 * with per-symbol locks, canonical per-user balance locks, slow-listener symbol
 * isolation, and deterministic CRC32 event-sourced WAL replay.
 */
public class MatchingEngine implements AutoCloseable {

    private static final int WAL_FRAME_MAGIC = 0x4D455731; // "MEW1"
    private static final byte WAL_OP_REGISTER_SYMBOL = 1;
    private static final byte WAL_OP_DEPOSIT = 2;
    private static final byte WAL_OP_SUBMIT_ORDER = 3;
    private static final byte WAL_OP_CANCEL_ORDER = 4;
    private static final byte WAL_OP_MODIFY_ORDER = 5;

    private static final class OrderNode {
        final String orderId;
        final String userId;
        final Side side;
        final long priceTicks;
        final StpMode stpMode;
        long remaining;
        PriceLevel level;
        OrderNode prev;
        OrderNode next;

        OrderNode(String orderId, String userId, Side side, long priceTicks, long remaining, StpMode stpMode) {
            this.orderId = orderId;
            this.userId = userId;
            this.side = side;
            this.priceTicks = priceTicks;
            this.remaining = remaining;
            this.stpMode = stpMode == null ? StpMode.NONE : stpMode;
        }
    }

    private static final class PriceLevel {
        final long priceTicks;
        long totalQty;
        int orderCount;
        OrderNode head;
        OrderNode tail;

        PriceLevel(long priceTicks) {
            this.priceTicks = priceTicks;
        }

        void addLast(OrderNode node) {
            node.level = this;
            node.prev = tail;
            node.next = null;
            if (tail != null) {
                tail.next = node;
            } else {
                head = node;
            }
            tail = node;
            totalQty += node.remaining;
            orderCount++;
        }

        void remove(OrderNode node) {
            if (node.prev != null) {
                node.prev.next = node.next;
            } else {
                head = node.next;
            }
            if (node.next != null) {
                node.next.prev = node.prev;
            } else {
                tail = node.prev;
            }
            totalQty -= node.remaining;
            orderCount--;
            node.prev = null;
            node.next = null;
            node.level = null;
        }
    }

    private static final class SymbolBook {
        final String symbol;
        final String baseAsset;
        final String quoteAsset;
        final ReentrantLock lock = new ReentrantLock();
        final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Comparator.reverseOrder());
        final TreeMap<Long, PriceLevel> asks = new TreeMap<>();
        final HashMap<String, OrderNode> ordersById = new HashMap<>();
        volatile Consumer<Trade> tradeListener;

        SymbolBook(String symbol, String baseAsset, String quoteAsset) {
            this.symbol = symbol;
            this.baseAsset = baseAsset;
            this.quoteAsset = quoteAsset;
        }

        TreeMap<Long, PriceLevel> bookSide(Side side) {
            return side == Side.BUY ? bids : asks;
        }

        TreeMap<Long, PriceLevel> oppositeSide(Side side) {
            return side == Side.BUY ? asks : bids;
        }

        void insertResting(OrderNode node) {
            TreeMap<Long, PriceLevel> sideMap = bookSide(node.side);
            PriceLevel lvl = sideMap.computeIfAbsent(node.priceTicks, PriceLevel::new);
            lvl.addLast(node);
            ordersById.put(node.orderId, node);
        }

        void unlinkResting(OrderNode node) {
            PriceLevel lvl = node.level;
            if (lvl != null) {
                TreeMap<Long, PriceLevel> sideMap = bookSide(node.side);
                lvl.remove(node);
                if (lvl.orderCount == 0) {
                    sideMap.remove(lvl.priceTicks);
                }
            }
            ordersById.remove(node.orderId);
        }
    }

    private static final class UserVault {
        final String userId;
        final ReentrantLock lock = new ReentrantLock();
        // asset -> long[2] where [0] = available, [1] = reserved
        final HashMap<String, long[]> assets = new HashMap<>();

        UserVault(String userId) {
            this.userId = userId;
        }

        long[] slot(String asset) {
            return assets.computeIfAbsent(asset, k -> new long[2]);
        }
    }

    private final ConcurrentHashMap<String, SymbolBook> books = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, UserVault> users = new ConcurrentHashMap<>();
    private final AtomicLong tradeSeq = new AtomicLong(0);

    private final Path walPath;
    private final ReentrantLock walOrderLock;
    private FileChannel walChannel;
    private DataOutputStream walOut;
    private boolean replaying = false;
    private volatile boolean closed = false;

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        this.walPath = walPath;
        this.walOrderLock = walPath != null ? new ReentrantLock() : null;
        if (walPath != null) {
            initAndReplayWal(walPath);
        }
    }

    private UserVault vault(String userId) {
        return users.computeIfAbsent(userId, UserVault::new);
    }

    private void lockTwoVaults(UserVault a, UserVault b, Runnable action) {
        if (a == b) {
            a.lock.lock();
            try {
                action.run();
            } finally {
                a.lock.unlock();
            }
            return;
        }
        UserVault first = a.userId.compareTo(b.userId) < 0 ? a : b;
        UserVault second = first == a ? b : a;
        first.lock.lock();
        try {
            second.lock.lock();
            try {
                action.run();
            } finally {
                second.lock.unlock();
            }
        } finally {
            first.lock.unlock();
        }
    }

    private static String[] parseSymbolParts(String symbol) {
        if (symbol == null) {
            return null;
        }
        int dash = symbol.indexOf('-');
        if (dash <= 0 || dash >= symbol.length() - 1 || symbol.indexOf('-', dash + 1) != -1) {
            return null;
        }
        String base = symbol.substring(0, dash);
        String quote = symbol.substring(dash + 1);
        if (base.isBlank() || quote.isBlank()) {
            return null;
        }
        return new String[]{base, quote};
    }

    private SymbolBook getOrRegisterSymbolInternal(String symbol, boolean logWal) {
        String[] parts = parseSymbolParts(symbol);
        if (parts == null) {
            throw new IllegalArgumentException("Invalid symbol format (expected BASE-QUOTE): " + symbol);
        }
        SymbolBook existing = books.get(symbol);
        if (existing != null) {
            return existing;
        }
        SymbolBook created = new SymbolBook(symbol, parts[0], parts[1]);
        SymbolBook prev = books.putIfAbsent(symbol, created);
        if (prev == null && logWal && walOrderLock != null && !replaying) {
            walOrderLock.lock();
            try {
                writeWalRegisterSymbol(symbol);
            } finally {
                walOrderLock.unlock();
            }
        }
        return prev != null ? prev : created;
    }

    public void registerSymbol(String symbol) {
        getOrRegisterSymbolInternal(symbol, true);
    }

    public void setTradeListener(String symbol, Consumer<Trade> listener) {
        if (symbol == null) {
            throw new IllegalArgumentException("symbol required");
        }
        SymbolBook book = getOrRegisterSymbolInternal(symbol, false);
        book.tradeListener = listener;
    }

    public void deposit(String userId, String asset, long amount) {
        if (userId == null || userId.isBlank() || asset == null || asset.isBlank()) {
            throw new IllegalArgumentException("userId and asset required");
        }
        if (amount <= 0) {
            throw new IllegalArgumentException("deposit amount must be > 0");
        }
        if (walOrderLock != null && !replaying) {
            walOrderLock.lock();
            try {
                applyDepositInternal(userId, asset, amount);
                writeWalDeposit(userId, asset, amount);
            } finally {
                walOrderLock.unlock();
            }
        } else {
            applyDepositInternal(userId, asset, amount);
        }
    }

    private void applyDepositInternal(String userId, String asset, long amount) {
        UserVault v = vault(userId);
        v.lock.lock();
        try {
            long[] slot = v.slot(asset);
            slot[0] = Math.addExact(slot[0], amount);
        } finally {
            v.lock.unlock();
        }
    }

    public BalanceSnapshot getBalance(String userId, String asset) {
        if (userId == null || asset == null) {
            return new BalanceSnapshot(0, 0);
        }
        UserVault v = users.get(userId);
        if (v == null) {
            return new BalanceSnapshot(0, 0);
        }
        v.lock.lock();
        try {
            long[] slot = v.assets.get(asset);
            return slot == null ? new BalanceSnapshot(0, 0) : new BalanceSnapshot(slot[0], slot[1]);
        } finally {
            v.lock.unlock();
        }
    }

    public OrderResult submitOrder(OrderRequest req) {
        if (req == null || req.orderId() == null || req.orderId().isBlank()
                || req.userId() == null || req.userId().isBlank()
                || req.symbol() == null || req.side() == null || req.type() == null) {
            return new OrderResult(req == null ? "" : String.valueOf(req.orderId()), OrderStatus.REJECTED, 0, 0, List.of());
        }
        if (req.quantity() <= 0 || (req.type() != OrderType.MARKET && req.priceTicks() <= 0)) {
            return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }
        String[] parts = parseSymbolParts(req.symbol());
        if (parts == null) {
            return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }

        SymbolBook book = getOrRegisterSymbolInternal(req.symbol(), true);
        book.lock.lock();
        try {
            OrderResult result;
            if (walOrderLock != null && !replaying) {
                walOrderLock.lock();
                try {
                    long baseSeq = tradeSeq.get();
                    result = executeSubmitUnderBookLock(book, req);
                    writeWalSubmit(req, baseSeq);
                } finally {
                    walOrderLock.unlock();
                }
            } else {
                result = executeSubmitUnderBookLock(book, req);
            }

            // Fire tradeListener OUTSIDE walOrderLock and OUTSIDE user vault locks,
            // while holding ONLY this symbol's book.lock!
            if (!replaying && !result.trades().isEmpty()) {
                Consumer<Trade> listener = book.tradeListener;
                if (listener != null) {
                    for (Trade tr : result.trades()) {
                        listener.accept(tr);
                    }
                }
            }
            return result;
        } finally {
            book.lock.unlock();
        }
    }

    private static boolean crosses(Side takerSide, OrderType type, long takerPrice, long makerPrice) {
        if (type == OrderType.MARKET) {
            return true;
        }
        return takerSide == Side.BUY ? takerPrice >= makerPrice : takerPrice <= makerPrice;
    }

    private OrderResult executeSubmitUnderBookLock(SymbolBook book, OrderRequest req) {
        if (book.ordersById.containsKey(req.orderId())) {
            return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }

        final StpMode stp = req.stpMode() == null ? StpMode.NONE : req.stpMode();
        final Side side = req.side();
        final OrderType type = req.type();
        final long qty = req.quantity();
        final long reqPrice = req.priceTicks();
        final UserVault takerVault = vault(req.userId());

        // 1. POST_ONLY check: reject if crosses best opposite price OR insufficient balance
        if (type == OrderType.POST_ONLY) {
            TreeMap<Long, PriceLevel> opp = book.oppositeSide(side);
            if (!opp.isEmpty()) {
                long bestOppPrice = opp.firstKey();
                if (crosses(side, OrderType.LIMIT, reqPrice, bestOppPrice)) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
                }
            }
            final long reserveNeeded;
            try {
                reserveNeeded = side == Side.BUY ? Math.multiplyExact(reqPrice, qty) : qty;
            } catch (ArithmeticException e) {
                return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
            }
            String reserveAsset = side == Side.BUY ? book.quoteAsset : book.baseAsset;
            if (!tryReserve(takerVault, reserveAsset, reserveNeeded)) {
                return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
            }
            book.insertResting(new OrderNode(req.orderId(), req.userId(), side, reqPrice, qty, stp));
            return new OrderResult(req.orderId(), OrderStatus.OPEN, 0, qty, List.of());
        }

        // 2. FOK pre-flight liquidity & balance check (all-or-nothing, zero maker mutation on reject)
        if (type == OrderType.FOK) {
            long fillable = dryRunFillableQty(book, req.userId(), side, OrderType.FOK, reqPrice, qty, stp);
            if (fillable < qty) {
                return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
            }
            final long reserveNeeded;
            try {
                reserveNeeded = side == Side.BUY ? Math.multiplyExact(reqPrice, qty) : qty;
            } catch (ArithmeticException e) {
                return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
            }
            String reserveAsset = side == Side.BUY ? book.quoteAsset : book.baseAsset;
            if (!tryReserve(takerVault, reserveAsset, reserveNeeded)) {
                return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
            }
            return matchOrderWithReservedFunds(book, req.orderId(), req.userId(), side, OrderType.FOK, reqPrice, qty, stp);
        }

        // 3. MARKET BUY: calculate exact fillable quote cost against asks and reserve exact cost
        if (type == OrderType.MARKET && side == Side.BUY) {
            long[] costAndQty;
            try {
                costAndQty = dryRunMarketBuyCost(book, req.userId(), qty, stp);
            } catch (ArithmeticException e) {
                return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
            }
            long actualCost = costAndQty[0];
            if (!tryReserve(takerVault, book.quoteAsset, actualCost)) {
                return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
            }
            return matchMarketBuyWithExactReserve(book, req.orderId(), req.userId(), qty, stp);
        }

        // 4. LIMIT, IOC, and MARKET SELL
        final long reserveNeeded;
        try {
            reserveNeeded = side == Side.BUY ? Math.multiplyExact(reqPrice, qty) : qty;
        } catch (ArithmeticException e) {
            return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }
        String reserveAsset = side == Side.BUY ? book.quoteAsset : book.baseAsset;
        if (!tryReserve(takerVault, reserveAsset, reserveNeeded)) {
            return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }
        return matchOrderWithReservedFunds(book, req.orderId(), req.userId(), side, type, reqPrice, qty, stp);
    }

    private boolean tryReserve(UserVault v, String asset, long amount) {
        v.lock.lock();
        try {
            long[] slot = v.slot(asset);
            if (slot[0] < amount) {
                return false;
            }
            slot[0] -= amount;
            slot[1] = Math.addExact(slot[1], amount);
            return true;
        } finally {
            v.lock.unlock();
        }
    }

    private void unreserve(UserVault v, String asset, long amount) {
        if (amount <= 0) {
            return;
        }
        v.lock.lock();
        try {
            long[] slot = v.slot(asset);
            slot[1] -= amount;
            slot[0] = Math.addExact(slot[0], amount);
        } finally {
            v.lock.unlock();
        }
    }

    private long dryRunFillableQty(
            SymbolBook book,
            String takerUserId,
            Side side,
            OrderType type,
            long reqPrice,
            long targetQty,
            StpMode stp
    ) {
        long fillable = 0;
        for (Map.Entry<Long, PriceLevel> entry : book.oppositeSide(side).entrySet()) {
            long lvlPrice = entry.getKey();
            if (!crosses(side, type, reqPrice, lvlPrice)) {
                break;
            }
            OrderNode cur = entry.getValue().head;
            while (cur != null) {
                if (cur.userId.equals(takerUserId) && stp != StpMode.NONE) {
                    if (stp == StpMode.CANCEL_NEWEST) {
                        return fillable;
                    }
                    // CANCEL_OLDEST cancels self resting order without contributing to fill
                    cur = cur.next;
                    continue;
                }
                long take = Math.min(targetQty - fillable, cur.remaining);
                fillable += take;
                if (fillable >= targetQty) {
                    return fillable;
                }
                cur = cur.next;
            }
        }
        return fillable;
    }

    private long[] dryRunMarketBuyCost(SymbolBook book, String buyerUserId, long targetQty, StpMode stp) {
        long cost = 0;
        long fillable = 0;
        for (PriceLevel lvl : book.asks.values()) {
            OrderNode cur = lvl.head;
            while (cur != null && fillable < targetQty) {
                if (cur.userId.equals(buyerUserId) && stp != StpMode.NONE) {
                    if (stp == StpMode.CANCEL_NEWEST) {
                        return new long[]{cost, fillable};
                    }
                    cur = cur.next;
                    continue;
                }
                long take = Math.min(targetQty - fillable, cur.remaining);
                cost = Math.addExact(cost, Math.multiplyExact(cur.priceTicks, take));
                fillable += take;
                cur = cur.next;
            }
            if (fillable >= targetQty) {
                break;
            }
        }
        return new long[]{cost, fillable};
    }

    private OrderResult matchMarketBuyWithExactReserve(
            SymbolBook book,
            String orderId,
            String buyerUserId,
            long qty,
            StpMode stp
    ) {
        UserVault buyerVault = vault(buyerUserId);
        List<Trade> trades = new ArrayList<>();
        long rem = qty;

        Iterator<Map.Entry<Long, PriceLevel>> levelIt = book.asks.entrySet().iterator();
        outer:
        while (levelIt.hasNext() && rem > 0) {
            PriceLevel lvl = levelIt.next().getValue();
            OrderNode maker = lvl.head;
            while (maker != null && rem > 0) {
                OrderNode nextMaker = maker.next;
                if (maker.userId.equals(buyerUserId) && stp != StpMode.NONE) {
                    if (stp == StpMode.CANCEL_NEWEST) {
                        break outer;
                    }
                    // CANCEL_OLDEST: cancel resting self ask and unreserve its BASE asset
                    long canceledQty = maker.remaining;
                    lvl.remove(maker);
                    book.ordersById.remove(maker.orderId);
                    unreserve(vault(maker.userId), book.baseAsset, canceledQty);
                    maker = nextMaker;
                    continue;
                }

                long fill = Math.min(rem, maker.remaining);
                long execPrice = maker.priceTicks;
                long cost = execPrice * fill;

                UserVault sellerVault = vault(maker.userId);
                lockTwoVaults(buyerVault, sellerVault, () -> {
                    long[] bQuote = buyerVault.slot(book.quoteAsset);
                    long[] bBase = buyerVault.slot(book.baseAsset);
                    long[] sBase = sellerVault.slot(book.baseAsset);
                    long[] sQuote = sellerVault.slot(book.quoteAsset);

                    bQuote[1] -= cost;
                    bBase[0] += fill;
                    sBase[1] -= fill;
                    sQuote[0] += cost;
                });

                rem -= fill;
                maker.remaining -= fill;
                lvl.totalQty -= fill;

                Trade tr = new Trade(
                        "tr-" + tradeSeq.incrementAndGet(),
                        book.symbol,
                        orderId,
                        maker.orderId,
                        buyerUserId,
                        maker.userId,
                        execPrice,
                        fill
                );
                trades.add(tr);

                if (maker.remaining == 0) {
                    lvl.remove(maker);
                    book.ordersById.remove(maker.orderId);
                }
                maker = nextMaker;
            }
            if (lvl.orderCount == 0) {
                levelIt.remove();
            }
        }

        long filled = qty - rem;
        OrderStatus status = rem == 0 ? OrderStatus.FILLED : (filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED);
        return new OrderResult(orderId, status, filled, 0, List.copyOf(trades));
    }

    private OrderResult matchOrderWithReservedFunds(
            SymbolBook book,
            String orderId,
            String takerUserId,
            Side side,
            OrderType type,
            long reqPrice,
            long qty,
            StpMode stp
    ) {
        UserVault takerVault = vault(takerUserId);
        List<Trade> trades = new ArrayList<>();
        long rem = qty;
        boolean canceledByStp = false;

        Iterator<Map.Entry<Long, PriceLevel>> levelIt = book.oppositeSide(side).entrySet().iterator();
        outer:
        while (levelIt.hasNext() && rem > 0) {
            Map.Entry<Long, PriceLevel> entry = levelIt.next();
            long lvlPrice = entry.getKey();
            if (!crosses(side, type, reqPrice, lvlPrice)) {
                break;
            }
            PriceLevel lvl = entry.getValue();
            OrderNode maker = lvl.head;
            while (maker != null && rem > 0) {
                OrderNode nextMaker = maker.next;
                if (maker.userId.equals(takerUserId) && stp != StpMode.NONE) {
                    if (stp == StpMode.CANCEL_NEWEST) {
                        canceledByStp = true;
                        break outer;
                    }
                    // CANCEL_OLDEST: cancel resting maker order and unfreeze maker's reserved funds
                    long makerRem = maker.remaining;
                    long makerUnfreeze = maker.side == Side.BUY ? maker.priceTicks * makerRem : makerRem;
                    String makerAsset = maker.side == Side.BUY ? book.quoteAsset : book.baseAsset;
                    lvl.remove(maker);
                    book.ordersById.remove(maker.orderId);
                    unreserve(vault(maker.userId), makerAsset, makerUnfreeze);
                    maker = nextMaker;
                    continue;
                }

                long fill = Math.min(rem, maker.remaining);
                long execPrice = maker.priceTicks;
                long execCost = execPrice * fill;

                UserVault makerVault = vault(maker.userId);
                if (side == Side.BUY) {
                    long frozenForFill = reqPrice * fill;
                    long refund = frozenForFill - execCost; // >= 0 price improvement refund!
                    lockTwoVaults(takerVault, makerVault, () -> {
                        long[] bQuote = takerVault.slot(book.quoteAsset);
                        long[] bBase = takerVault.slot(book.baseAsset);
                        long[] sBase = makerVault.slot(book.baseAsset);
                        long[] sQuote = makerVault.slot(book.quoteAsset);

                        bQuote[1] -= frozenForFill;
                        bQuote[0] += refund;
                        bBase[0] += fill;

                        sBase[1] -= fill;
                        sQuote[0] += execCost;
                    });
                } else {
                    lockTwoVaults(takerVault, makerVault, () -> {
                        long[] sBase = takerVault.slot(book.baseAsset);
                        long[] sQuote = takerVault.slot(book.quoteAsset);
                        long[] bQuote = makerVault.slot(book.quoteAsset);
                        long[] bBase = makerVault.slot(book.baseAsset);

                        sBase[1] -= fill;
                        sQuote[0] += execCost;

                        bQuote[1] -= execCost;
                        bBase[0] += fill;
                    });
                }

                rem -= fill;
                maker.remaining -= fill;
                lvl.totalQty -= fill;

                String buyOrd = side == Side.BUY ? orderId : maker.orderId;
                String sellOrd = side == Side.SELL ? orderId : maker.orderId;
                String buyer = side == Side.BUY ? takerUserId : maker.userId;
                String seller = side == Side.SELL ? takerUserId : maker.userId;

                Trade tr = new Trade(
                        "tr-" + tradeSeq.incrementAndGet(),
                        book.symbol,
                        buyOrd,
                        sellOrd,
                        buyer,
                        seller,
                        execPrice,
                        fill
                );
                trades.add(tr);

                if (maker.remaining == 0) {
                    lvl.remove(maker);
                    book.ordersById.remove(maker.orderId);
                }
                maker = nextMaker;
            }
            if (lvl.orderCount == 0) {
                levelIt.remove();
            }
        }

        long filled = qty - rem;
        if (rem == 0) {
            return new OrderResult(orderId, OrderStatus.FILLED, filled, 0, List.copyOf(trades));
        }

        // Remaining unfilled quantity > 0
        if (type == OrderType.LIMIT && !canceledByStp) {
            book.insertResting(new OrderNode(orderId, takerUserId, side, reqPrice, rem, stp));
            OrderStatus st = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
            return new OrderResult(orderId, st, filled, rem, List.copyOf(trades));
        }

        // IOC, MARKET SELL, or LIMIT stopped by STP CANCEL_NEWEST -> immediately unreserve remainder!
        long unfreezeAmt = side == Side.BUY ? reqPrice * rem : rem;
        String unfreezeAsset = side == Side.BUY ? book.quoteAsset : book.baseAsset;
        unreserve(takerVault, unfreezeAsset, unfreezeAmt);
        OrderStatus st = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED;
        return new OrderResult(orderId, st, filled, 0, List.copyOf(trades));
    }

    public boolean cancelOrder(String symbol, String orderId) {
        if (symbol == null || orderId == null) {
            return false;
        }
        SymbolBook book = books.get(symbol);
        if (book == null) {
            return false;
        }
        book.lock.lock();
        try {
            if (walOrderLock != null && !replaying) {
                walOrderLock.lock();
                try {
                    boolean ok = executeCancelUnderBookLock(book, orderId);
                    if (ok) {
                        writeWalCancel(symbol, orderId);
                    }
                    return ok;
                } finally {
                    walOrderLock.unlock();
                }
            }
            return executeCancelUnderBookLock(book, orderId);
        } finally {
            book.lock.unlock();
        }
    }

    private boolean executeCancelUnderBookLock(SymbolBook book, String orderId) {
        OrderNode node = book.ordersById.get(orderId);
        if (node == null) {
            return false;
        }
        long rem = node.remaining;
        long unfreezeAmt = node.side == Side.BUY ? node.priceTicks * rem : rem;
        String asset = node.side == Side.BUY ? book.quoteAsset : book.baseAsset;

        book.unlinkResting(node);
        unreserve(vault(node.userId), asset, unfreezeAmt);
        return true;
    }

    public OrderResult modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        if (symbol == null || orderId == null || newPriceTicks <= 0 || newQuantity <= 0) {
            return new OrderResult(orderId == null ? "" : orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }
        SymbolBook book = books.get(symbol);
        if (book == null) {
            return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }

        book.lock.lock();
        try {
            OrderResult res;
            if (walOrderLock != null && !replaying) {
                walOrderLock.lock();
                try {
                    long baseSeq = tradeSeq.get();
                    res = executeModifyUnderBookLock(book, orderId, newPriceTicks, newQuantity);
                    if (res.status() != OrderStatus.REJECTED) {
                        writeWalModify(symbol, orderId, newPriceTicks, newQuantity, baseSeq);
                    }
                } finally {
                    walOrderLock.unlock();
                }
            } else {
                res = executeModifyUnderBookLock(book, orderId, newPriceTicks, newQuantity);
            }

            if (!replaying && !res.trades().isEmpty()) {
                Consumer<Trade> listener = book.tradeListener;
                if (listener != null) {
                    for (Trade tr : res.trades()) {
                        listener.accept(tr);
                    }
                }
            }
            return res;
        } finally {
            book.lock.unlock();
        }
    }

    private OrderResult executeModifyUnderBookLock(
            SymbolBook book,
            String orderId,
            long newPriceTicks,
            long newQuantity
    ) {
        OrderNode node = book.ordersById.get(orderId);
        if (node == null) {
            return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }

        // Case 1: Same price & quantity <= current remaining -> preserve exact FIFO queue position!
        if (newPriceTicks == node.priceTicks && newQuantity <= node.remaining) {
            long delta = node.remaining - newQuantity;
            if (delta > 0) {
                node.remaining = newQuantity;
                node.level.totalQty -= delta;
                long release = node.side == Side.BUY ? node.priceTicks * delta : delta;
                String asset = node.side == Side.BUY ? book.quoteAsset : book.baseAsset;
                unreserve(vault(node.userId), asset, release);
            }
            return new OrderResult(orderId, OrderStatus.OPEN, 0, newQuantity, List.of());
        }

        // Case 2: Price change or quantity increase -> verify funds first without touching order if insufficient!
        final long oldReserved = node.side == Side.BUY ? node.priceTicks * node.remaining : node.remaining;
        final long newReserved;
        try {
            newReserved = node.side == Side.BUY ? Math.multiplyExact(newPriceTicks, newQuantity) : newQuantity;
        } catch (ArithmeticException e) {
            return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }

        String reserveAsset = node.side == Side.BUY ? book.quoteAsset : book.baseAsset;
        UserVault userVault = vault(node.userId);
        userVault.lock.lock();
        try {
            long[] slot = userVault.slot(reserveAsset);
            long diffNeeded = newReserved - oldReserved;
            if (diffNeeded > 0 && slot[0] < diffNeeded) {
                return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
            }
            slot[0] -= diffNeeded;
            slot[1] += diffNeeded;
        } finally {
            userVault.lock.unlock();
        }

        String uid = node.userId;
        Side side = node.side;
        StpMode stp = node.stpMode;
        book.unlinkResting(node);

        return matchOrderWithReservedFunds(book, orderId, uid, side, OrderType.LIMIT, newPriceTicks, newQuantity, stp);
    }

    public OrderBookSnapshot getOrderBook(String symbol, int depth) {
        if (symbol == null || depth <= 0) {
            return new OrderBookSnapshot(symbol, List.of(), List.of());
        }
        SymbolBook book = books.get(symbol);
        if (book == null) {
            return new OrderBookSnapshot(symbol, List.of(), List.of());
        }
        book.lock.lock();
        try {
            List<BookLevel> bidLevels = new ArrayList<>(Math.min(depth, book.bids.size()));
            for (PriceLevel lvl : book.bids.values()) {
                if (bidLevels.size() >= depth) {
                    break;
                }
                if (lvl.orderCount > 0 && lvl.totalQty > 0) {
                    bidLevels.add(new BookLevel(lvl.priceTicks, lvl.totalQty, lvl.orderCount));
                }
            }

            List<BookLevel> askLevels = new ArrayList<>(Math.min(depth, book.asks.size()));
            for (PriceLevel lvl : book.asks.values()) {
                if (askLevels.size() >= depth) {
                    break;
                }
                if (lvl.orderCount > 0 && lvl.totalQty > 0) {
                    askLevels.add(new BookLevel(lvl.priceTicks, lvl.totalQty, lvl.orderCount));
                }
            }

            return new OrderBookSnapshot(symbol, List.copyOf(bidLevels), List.copyOf(askLevels));
        } finally {
            book.lock.unlock();
        }
    }

    public String getStateDigest() {
        List<String> sortedSymbols = new ArrayList<>(books.keySet());
        Collections.sort(sortedSymbols);

        List<SymbolBook> lockedBooks = new ArrayList<>(sortedSymbols.size());
        for (String sym : sortedSymbols) {
            SymbolBook b = books.get(sym);
            if (b != null) {
                b.lock.lock();
                lockedBooks.add(b);
            }
        }
        try {
            List<String> sortedUsers = new ArrayList<>(users.keySet());
            Collections.sort(sortedUsers);
            List<UserVault> lockedUsers = new ArrayList<>(sortedUsers.size());
            for (String uid : sortedUsers) {
                UserVault v = users.get(uid);
                if (v != null) {
                    v.lock.lock();
                    lockedUsers.add(v);
                }
            }
            try {
                MessageDigest md = MessageDigest.getInstance("SHA-256");
                for (SymbolBook b : lockedBooks) {
                    updateUtf8(md, "SYM:" + b.symbol + ";BIDS:");
                    for (PriceLevel lvl : b.bids.values()) {
                        if (lvl.orderCount <= 0) continue;
                        updateUtf8(md, lvl.priceTicks + ":" + lvl.totalQty + ":" + lvl.orderCount + "[");
                        OrderNode cur = lvl.head;
                        while (cur != null) {
                            updateUtf8(md, cur.orderId + "," + cur.userId + "," + cur.remaining + ";");
                            cur = cur.next;
                        }
                        updateUtf8(md, "]");
                    }
                    updateUtf8(md, ";ASKS:");
                    for (PriceLevel lvl : b.asks.values()) {
                        if (lvl.orderCount <= 0) continue;
                        updateUtf8(md, lvl.priceTicks + ":" + lvl.totalQty + ":" + lvl.orderCount + "[");
                        OrderNode cur = lvl.head;
                        while (cur != null) {
                            updateUtf8(md, cur.orderId + "," + cur.userId + "," + cur.remaining + ";");
                            cur = cur.next;
                        }
                        updateUtf8(md, "]");
                    }
                    updateUtf8(md, "\n");
                }

                for (UserVault v : lockedUsers) {
                    TreeSet<String> assetNames = new TreeSet<>(v.assets.keySet());
                    StringBuilder sb = new StringBuilder();
                    for (String asset : assetNames) {
                        long[] slot = v.assets.get(asset);
                        if (slot != null && (slot[0] != 0 || slot[1] != 0)) {
                            sb.append(asset).append('=').append(slot[0]).append('/').append(slot[1]).append(';');
                        }
                    }
                    if (!sb.isEmpty()) {
                        updateUtf8(md, "USR:" + v.userId + ":" + sb + "\n");
                    }
                }
                return HexFormat.of().formatHex(md.digest());
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            } finally {
                for (int i = lockedUsers.size() - 1; i >= 0; i--) {
                    lockedUsers.get(i).lock.unlock();
                }
            }
        } finally {
            for (int i = lockedBooks.size() - 1; i >= 0; i--) {
                lockedBooks.get(i).lock.unlock();
            }
        }
    }

    private static void updateUtf8(MessageDigest md, String s) {
        md.update(s.getBytes(StandardCharsets.UTF_8));
    }

    // --- Event-Sourced CRC32 WAL Persistence & Replay ---

    private void initAndReplayWal(Path path) {
        try {
            if (path.getParent() != null) {
                Files.createDirectories(path.getParent());
            }
            long validEnd = 0;
            if (Files.exists(path) && Files.size(path) > 0) {
                replaying = true;
                try {
                    validEnd = replayExistingWal(path);
                } finally {
                    replaying = false;
                }
            }

            walChannel = FileChannel.open(
                    path,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE
            );
            if (walChannel.size() > validEnd) {
                walChannel.truncate(validEnd);
            }
            walChannel.position(validEnd);
            walOut = new DataOutputStream(new BufferedOutputStream(
                    java.nio.channels.Channels.newOutputStream(walChannel), 32768));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to initialize MatchingEngine WAL", e);
        }
    }

    private long replayExistingWal(Path path) throws IOException {
        byte[] all = Files.readAllBytes(path);
        int offset = 0;
        while (offset + 12 <= all.length) {
            ByteBuffer hdr = ByteBuffer.wrap(all, offset, 12);
            int magic = hdr.getInt();
            if (magic != WAL_FRAME_MAGIC) {
                break;
            }
            int expectedCrc = hdr.getInt();
            int len = hdr.getInt();
            if (len <= 0 || offset + 12L + len > all.length) {
                break;
            }
            CRC32 crc = new CRC32();
            crc.update(all, offset + 12, len);
            if ((int) crc.getValue() != expectedCrc) {
                break;
            }

            try (DataInputStream in = new DataInputStream(
                    new BufferedInputStream(new java.io.ByteArrayInputStream(all, offset + 12, len)))) {
                applyWalPayload(in);
            }
            offset += 12 + len;
        }
        return offset;
    }

    private void applyWalPayload(DataInputStream in) throws IOException {
        byte op = in.readByte();
        switch (op) {
            case WAL_OP_REGISTER_SYMBOL -> {
                String sym = in.readUTF();
                registerSymbol(sym);
            }
            case WAL_OP_DEPOSIT -> {
                String uid = in.readUTF();
                String asset = in.readUTF();
                long amt = in.readLong();
                deposit(uid, asset, amt);
            }
            case WAL_OP_SUBMIT_ORDER -> {
                long baseSeq = in.readLong();
                String oid = in.readUTF();
                String uid = in.readUTF();
                String sym = in.readUTF();
                Side side = Side.values()[in.readByte()];
                OrderType type = OrderType.values()[in.readByte()];
                long price = in.readLong();
                long qty = in.readLong();
                StpMode stp = StpMode.values()[in.readByte()];
                tradeSeq.set(baseSeq);
                submitOrder(new OrderRequest(oid, uid, sym, side, type, price, qty, stp));
            }
            case WAL_OP_CANCEL_ORDER -> {
                String sym = in.readUTF();
                String oid = in.readUTF();
                cancelOrder(sym, oid);
            }
            case WAL_OP_MODIFY_ORDER -> {
                long baseSeq = in.readLong();
                String sym = in.readUTF();
                String oid = in.readUTF();
                long newPrice = in.readLong();
                long newQty = in.readLong();
                tradeSeq.set(baseSeq);
                modifyOrder(sym, oid, newPrice, newQty);
            }
            default -> throw new IOException("Unknown WAL op: " + op);
        }
    }

    private interface PayloadWriter {
        void write(DataOutputStream out) throws IOException;
    }

    private void appendWalFrame(PayloadWriter writer) {
        if (walOut == null || closed) {
            return;
        }
        try {
            java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream(128);
            try (DataOutputStream dout = new DataOutputStream(baos)) {
                writer.write(dout);
            }
            byte[] payload = baos.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(payload);

            walOut.writeInt(WAL_FRAME_MAGIC);
            walOut.writeInt((int) crc.getValue());
            walOut.writeInt(payload.length);
            walOut.write(payload);
            walOut.flush();
        } catch (IOException e) {
            throw new UncheckedIOException("WAL write failed", e);
        }
    }

    private void writeWalRegisterSymbol(String symbol) {
        appendWalFrame(out -> {
            out.writeByte(WAL_OP_REGISTER_SYMBOL);
            out.writeUTF(symbol);
        });
    }

    private void writeWalDeposit(String userId, String asset, long amount) {
        appendWalFrame(out -> {
            out.writeByte(WAL_OP_DEPOSIT);
            out.writeUTF(userId);
            out.writeUTF(asset);
            out.writeLong(amount);
        });
    }

    private void writeWalSubmit(OrderRequest req, long baseSeq) {
        appendWalFrame(out -> {
            out.writeByte(WAL_OP_SUBMIT_ORDER);
            out.writeLong(baseSeq);
            out.writeUTF(req.orderId());
            out.writeUTF(req.userId());
            out.writeUTF(req.symbol());
            out.writeByte(req.side().ordinal());
            out.writeByte(req.type().ordinal());
            out.writeLong(req.priceTicks());
            out.writeLong(req.quantity());
            out.writeByte((req.stpMode() == null ? StpMode.NONE : req.stpMode()).ordinal());
        });
    }

    private void writeWalCancel(String symbol, String orderId) {
        appendWalFrame(out -> {
            out.writeByte(WAL_OP_CANCEL_ORDER);
            out.writeUTF(symbol);
            out.writeUTF(orderId);
        });
    }

    private void writeWalModify(String symbol, String orderId, long newPriceTicks, long newQuantity, long baseSeq) {
        appendWalFrame(out -> {
            out.writeByte(WAL_OP_MODIFY_ORDER);
            out.writeLong(baseSeq);
            out.writeUTF(symbol);
            out.writeUTF(orderId);
            out.writeLong(newPriceTicks);
            out.writeLong(newQuantity);
        });
    }

    @Override
    public void close() {
        if (walOrderLock == null) {
            closed = true;
            return;
        }
        walOrderLock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            if (walOut != null) {
                try {
                    walOut.flush();
                } catch (IOException ignored) {
                }
            }
            if (walChannel != null) {
                try {
                    walChannel.force(true);
                    walChannel.close();
                } catch (IOException ignored) {
                }
                walChannel = null;
            }
            walOut = null;
        } finally {
            walOrderLock.unlock();
        }
    }
}
