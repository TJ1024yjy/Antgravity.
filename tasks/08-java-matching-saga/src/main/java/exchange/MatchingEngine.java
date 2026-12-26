package exchange;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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
 * Fine-grained concurrent limit order book matching engine with deterministic WAL replay.
 * Lock hierarchy: SymbolBook.lock (sorted by symbol) -> Account.lock (sorted by userId) -> walLock.
 * Trade listeners are ALWAYS invoked outside all locks.
 */
public class MatchingEngine implements AutoCloseable {
    private static final class Account {
        final String userId;
        final ReentrantLock lock = new ReentrantLock();
        final Map<String, long[]> balances = new HashMap<>(); // asset -> [available, reserved]

        Account(String userId) {
            this.userId = userId;
        }

        long[] getOrCreate(String asset) {
            return balances.computeIfAbsent(asset, k -> new long[2]);
        }
    }

    private static final class RestingOrder {
        final String orderId;
        final String userId;
        final String symbol;
        final Side side;
        final long priceTicks;
        final StpMode stpMode;
        long remaining;
        RestingOrder prev;
        RestingOrder next;

        RestingOrder(String orderId, String userId, String symbol, Side side, long priceTicks, long remaining, StpMode stpMode) {
            this.orderId = orderId;
            this.userId = userId;
            this.symbol = symbol;
            this.side = side;
            this.priceTicks = priceTicks;
            this.remaining = remaining;
            this.stpMode = stpMode == null ? StpMode.NONE : stpMode;
        }
    }

    private static final class PriceLevel {
        final long priceTicks;
        RestingOrder head;
        RestingOrder tail;
        long totalQuantity;
        int orderCount;

        PriceLevel(long priceTicks) {
            this.priceTicks = priceTicks;
        }

        void addTail(RestingOrder ord) {
            ord.prev = tail;
            ord.next = null;
            if (tail != null) {
                tail.next = ord;
            } else {
                head = ord;
            }
            tail = ord;
            totalQuantity += ord.remaining;
            orderCount++;
        }

        void remove(RestingOrder ord) {
            if (ord.prev != null) {
                ord.prev.next = ord.next;
            } else {
                head = ord.next;
            }
            if (ord.next != null) {
                ord.next.prev = ord.prev;
            } else {
                tail = ord.prev;
            }
            ord.prev = null;
            ord.next = null;
            totalQuantity -= ord.remaining;
            orderCount--;
        }

        boolean isEmpty() {
            return orderCount == 0;
        }
    }

    private static final class SymbolBook {
        final String symbol;
        final String base;
        final String quote;
        final ReentrantLock lock = new ReentrantLock();
        final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Comparator.reverseOrder());
        final TreeMap<Long, PriceLevel> asks = new TreeMap<>();
        final Map<String, RestingOrder> orderIndex = new HashMap<>();
        volatile Consumer<Trade> listener;

        SymbolBook(String symbol) {
            this.symbol = symbol;
            int dash = symbol.indexOf('-');
            if (dash <= 0 || dash >= symbol.length() - 1) {
                throw new IllegalArgumentException("Invalid symbol format: " + symbol);
            }
            this.base = symbol.substring(0, dash);
            this.quote = symbol.substring(dash + 1);
        }

        TreeMap<Long, PriceLevel> oppositeBook(Side side) {
            return side == Side.BUY ? asks : bids;
        }

        TreeMap<Long, PriceLevel> sameBook(Side side) {
            return side == Side.BUY ? bids : asks;
        }

        void addResting(RestingOrder ord) {
            TreeMap<Long, PriceLevel> sideBook = sameBook(ord.side);
            PriceLevel lvl = sideBook.computeIfAbsent(ord.priceTicks, PriceLevel::new);
            lvl.addTail(ord);
            orderIndex.put(ord.orderId, ord);
        }

        void removeResting(RestingOrder ord) {
            TreeMap<Long, PriceLevel> sideBook = sameBook(ord.side);
            PriceLevel lvl = sideBook.get(ord.priceTicks);
            if (lvl != null) {
                lvl.remove(ord);
                if (lvl.isEmpty()) {
                    sideBook.remove(ord.priceTicks);
                }
            }
            orderIndex.remove(ord.orderId);
        }
    }

    private final ConcurrentHashMap<String, Account> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, SymbolBook> books = new ConcurrentHashMap<>();
    private final AtomicLong tradeSeq = new AtomicLong(0);
    private final Path walPath;
    private final Object walLock = new Object();
    private BufferedWriter walWriter;
    private boolean replaying = false;

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        this.walPath = walPath;
        if (walPath != null) {
            try {
                if (walPath.getParent() != null) {
                    Files.createDirectories(walPath.getParent());
                }
                if (Files.exists(walPath)) {
                    replayWal(walPath);
                }
                this.walWriter = Files.newBufferedWriter(
                        walPath,
                        StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND
                );
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }

    private static String dec(String s) {
        return URLDecoder.decode(s, StandardCharsets.UTF_8);
    }

    private void appendWal(String line) {
        if (replaying || walWriter == null) {
            return;
        }
        synchronized (walLock) {
            try {
                walWriter.write(line);
                walWriter.newLine();
                walWriter.flush();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private void replayWal(Path path) throws IOException {
        replaying = true;
        try (BufferedReader br = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isEmpty()) {
                    continue;
                }
                String[] parts = line.split("\t");
                switch (parts[0]) {
                    case "REG" -> registerSymbol(dec(parts[1]));
                    case "DEP" -> deposit(dec(parts[1]), dec(parts[2]), Long.parseLong(parts[3]));
                    case "SUB" -> submitOrder(new OrderRequest(
                            dec(parts[1]),
                            dec(parts[2]),
                            dec(parts[3]),
                            Side.valueOf(parts[4]),
                            OrderType.valueOf(parts[5]),
                            Long.parseLong(parts[6]),
                            Long.parseLong(parts[7]),
                            StpMode.valueOf(parts[8])
                    ));
                    case "CAN" -> cancelOrder(dec(parts[1]), dec(parts[2]));
                    case "MOD" -> modifyOrder(
                            dec(parts[1]),
                            dec(parts[2]),
                            Long.parseLong(parts[3]),
                            Long.parseLong(parts[4])
                    );
                    default -> throw new IllegalStateException("Unknown WAL op: " + parts[0]);
                }
            }
        } finally {
            replaying = false;
        }
    }

    private Account getOrCreateAccount(String userId) {
        return accounts.computeIfAbsent(userId, Account::new);
    }

    private SymbolBook getOrCreateBook(String symbol) {
        return books.computeIfAbsent(symbol, SymbolBook::new);
    }

    private void lockPair(Account a, Account b, Runnable action) {
        if (a == b) {
            a.lock.lock();
            try {
                action.run();
            } finally {
                a.lock.unlock();
            }
            return;
        }
        Account first = a.userId.compareTo(b.userId) < 0 ? a : b;
        Account second = first == a ? b : a;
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

    public void registerSymbol(String symbol) {
        getOrCreateBook(symbol);
        appendWal("REG\t" + enc(symbol));
    }

    public void setTradeListener(String symbol, Consumer<Trade> listener) {
        getOrCreateBook(symbol).listener = listener;
    }

    public void deposit(String userId, String asset, long amount) {
        if (amount < 0) {
            throw new IllegalArgumentException("deposit amount must be >= 0");
        }
        Account acc = getOrCreateAccount(userId);
        acc.lock.lock();
        try {
            long[] bal = acc.getOrCreate(asset);
            bal[0] += amount;
            appendWal("DEP\t" + enc(userId) + "\t" + enc(asset) + "\t" + amount);
        } finally {
            acc.lock.unlock();
        }
    }

    public BalanceSnapshot getBalance(String userId, String asset) {
        Account acc = accounts.get(userId);
        if (acc == null) {
            return new BalanceSnapshot(0, 0);
        }
        acc.lock.lock();
        try {
            long[] bal = acc.balances.get(asset);
            return bal == null ? new BalanceSnapshot(0, 0) : new BalanceSnapshot(bal[0], bal[1]);
        } finally {
            acc.lock.unlock();
        }
    }

    private static boolean crosses(Side side, OrderType type, long takerPrice, long makerPrice) {
        if (type == OrderType.MARKET) {
            return true;
        }
        return side == Side.BUY ? takerPrice >= makerPrice : takerPrice <= makerPrice;
    }

    private void unreserveOrderLocked(SymbolBook book, RestingOrder ord) {
        Account acc = getOrCreateAccount(ord.userId);
        acc.lock.lock();
        try {
            if (ord.side == Side.BUY) {
                long[] qb = acc.getOrCreate(book.quote);
                long amount = ord.remaining * ord.priceTicks;
                qb[1] -= amount;
                qb[0] += amount;
            } else {
                long[] bb = acc.getOrCreate(book.base);
                bb[1] -= ord.remaining;
                bb[0] += ord.remaining;
            }
        } finally {
            acc.lock.unlock();
        }
    }

    private boolean tryReserve(Account acc, String asset, long amount) {
        acc.lock.lock();
        try {
            long[] bal = acc.getOrCreate(asset);
            if (bal[0] < amount) {
                return false;
            }
            bal[0] -= amount;
            bal[1] += amount;
            return true;
        } finally {
            acc.lock.unlock();
        }
    }

    private void releaseReserve(Account acc, String asset, long amount) {
        if (amount <= 0) {
            return;
        }
        acc.lock.lock();
        try {
            long[] bal = acc.getOrCreate(asset);
            bal[1] -= amount;
            bal[0] += amount;
        } finally {
            acc.lock.unlock();
        }
    }

    private long[] dryRunFill(SymbolBook book, OrderRequest req) {
        // Returns [fillableQty, totalCost]
        TreeMap<Long, PriceLevel> opp = book.oppositeBook(req.side());
        StpMode stp = req.stpMode() == null ? StpMode.NONE : req.stpMode();
        long rem = req.quantity();
        long fillable = 0;
        long totalCost = 0;

        outer:
        for (PriceLevel lvl : opp.values()) {
            if (!crosses(req.side(), req.type(), req.priceTicks(), lvl.priceTicks)) {
                break;
            }
            RestingOrder cur = lvl.head;
            while (cur != null && rem > 0) {
                if (cur.userId.equals(req.userId())) {
                    if (stp == StpMode.CANCEL_NEWEST) {
                        break outer;
                    }
                    if (stp == StpMode.CANCEL_OLDEST) {
                        cur = cur.next;
                        continue;
                    }
                }
                long take = Math.min(rem, cur.remaining);
                rem -= take;
                fillable += take;
                totalCost += take * cur.priceTicks;
                cur = cur.next;
            }
            if (rem == 0) {
                break;
            }
        }
        return new long[]{fillable, totalCost};
    }

    private OrderResult matchWithReserved(
            SymbolBook book,
            String orderId,
            String userId,
            Side side,
            OrderType type,
            long priceTicks,
            long quantity,
            StpMode stpMode,
            List<Trade> outTrades
    ) {
        StpMode stp = stpMode == null ? StpMode.NONE : stpMode;
        Account taker = getOrCreateAccount(userId);
        TreeMap<Long, PriceLevel> opp = book.oppositeBook(side);
        long rem = quantity;
        boolean stoppedByStp = false;

        outer:
        while (rem > 0 && !opp.isEmpty()) {
            Map.Entry<Long, PriceLevel> bestEntry = opp.firstEntry();
            PriceLevel lvl = bestEntry.getValue();
            if (!crosses(side, type, priceTicks, lvl.priceTicks)) {
                break;
            }

            while (rem > 0 && lvl.head != null) {
                RestingOrder maker = lvl.head;
                if (maker.userId.equals(userId)) {
                    if (stp == StpMode.CANCEL_NEWEST) {
                        stoppedByStp = true;
                        break outer;
                    }
                    if (stp == StpMode.CANCEL_OLDEST) {
                        lvl.remove(maker);
                        book.orderIndex.remove(maker.orderId);
                        unreserveOrderLocked(book, maker);
                        if (lvl.isEmpty()) {
                            opp.remove(lvl.priceTicks);
                        }
                        continue;
                    }
                }

                long fill = Math.min(rem, maker.remaining);
                long tradePrice = maker.priceTicks;
                long cost = tradePrice * fill;
                Account makerAcc = getOrCreateAccount(maker.userId);

                if (side == Side.BUY) {
                    long refund = type == OrderType.MARKET ? 0L : (priceTicks - tradePrice) * fill;
                    lockPair(taker, makerAcc, () -> {
                        long[] tq = taker.getOrCreate(book.quote);
                        tq[1] -= (cost + refund);
                        tq[0] += refund;
                        taker.getOrCreate(book.base)[0] += fill;
                        makerAcc.getOrCreate(book.base)[1] -= fill;
                        makerAcc.getOrCreate(book.quote)[0] += cost;
                    });
                } else {
                    lockPair(taker, makerAcc, () -> {
                        taker.getOrCreate(book.base)[1] -= fill;
                        taker.getOrCreate(book.quote)[0] += cost;
                        makerAcc.getOrCreate(book.quote)[1] -= cost;
                        makerAcc.getOrCreate(book.base)[0] += fill;
                    });
                }

                rem -= fill;
                maker.remaining -= fill;
                lvl.totalQuantity -= fill;

                String buyOrd = side == Side.BUY ? orderId : maker.orderId;
                String sellOrd = side == Side.SELL ? orderId : maker.orderId;
                String buyer = side == Side.BUY ? userId : maker.userId;
                String seller = side == Side.SELL ? userId : maker.userId;

                outTrades.add(new Trade(
                        "tr-" + tradeSeq.incrementAndGet(),
                        book.symbol,
                        buyOrd,
                        sellOrd,
                        buyer,
                        seller,
                        tradePrice,
                        fill
                ));

                if (maker.remaining == 0) {
                    lvl.remove(maker);
                    book.orderIndex.remove(maker.orderId);
                }
            }
            if (lvl.isEmpty()) {
                opp.remove(lvl.priceTicks);
            }
        }

        long filled = quantity - rem;
        OrderStatus status;
        if (rem == 0) {
            status = OrderStatus.FILLED;
        } else if (type == OrderType.LIMIT && !stoppedByStp) {
            RestingOrder resting = new RestingOrder(orderId, userId, book.symbol, side, priceTicks, rem, stp);
            book.addResting(resting);
            status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
        } else {
            // Release unfilled reserve (for MARKET BUY, totalCost was exact; for others release remainder)
            if (side == Side.BUY && type != OrderType.MARKET) {
                releaseReserve(taker, book.quote, rem * priceTicks);
            } else if (side == Side.SELL) {
                releaseReserve(taker, book.base, rem);
            }
            status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED;
        }

        return new OrderResult(orderId, status, filled, rem, outTrades);
    }

    public OrderResult submitOrder(OrderRequest req) {
        if (req == null || req.quantity() <= 0) {
            return new OrderResult(req == null ? "" : req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }
        if (req.type() != OrderType.MARKET && req.priceTicks() <= 0) {
            return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
        }

        SymbolBook book = getOrCreateBook(req.symbol());
        StpMode stp = req.stpMode() == null ? StpMode.NONE : req.stpMode();
        Account taker = getOrCreateAccount(req.userId());
        List<Trade> trades = new ArrayList<>();
        OrderResult result;
        Consumer<Trade> listener;

        book.lock.lock();
        try {
            if (book.orderIndex.containsKey(req.orderId())) {
                return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, 0, List.of());
            }

            if (req.type() == OrderType.POST_ONLY) {
                TreeMap<Long, PriceLevel> opp = book.oppositeBook(req.side());
                if (!opp.isEmpty() && crosses(req.side(), OrderType.LIMIT, req.priceTicks(), opp.firstKey())) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, req.quantity(), List.of());
                }
                String resAsset = req.side() == Side.BUY ? book.quote : book.base;
                long resAmount = req.side() == Side.BUY ? req.priceTicks() * req.quantity() : req.quantity();
                if (!tryReserve(taker, resAsset, resAmount)) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, req.quantity(), List.of());
                }
                book.addResting(new RestingOrder(
                        req.orderId(), req.userId(), book.symbol, req.side(), req.priceTicks(), req.quantity(), stp
                ));
                appendWal(subWalLine(req, stp));
                return new OrderResult(req.orderId(), OrderStatus.OPEN, 0, req.quantity(), List.of());
            }

            if (req.type() == OrderType.FOK) {
                long[] sim = dryRunFill(book, req);
                if (sim[0] < req.quantity()) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, req.quantity(), List.of());
                }
                String resAsset = req.side() == Side.BUY ? book.quote : book.base;
                long resAmount = req.side() == Side.BUY ? req.priceTicks() * req.quantity() : req.quantity();
                if (!tryReserve(taker, resAsset, resAmount)) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, req.quantity(), List.of());
                }
                result = matchWithReserved(book, req.orderId(), req.userId(), req.side(), req.type(), req.priceTicks(), req.quantity(), stp, trades);
                appendWal(subWalLine(req, stp));
                listener = book.listener;
            } else if (req.type() == OrderType.MARKET && req.side() == Side.BUY) {
                long[] sim = dryRunFill(book, req);
                if (sim[0] == 0) {
                    return new OrderResult(req.orderId(), OrderStatus.CANCELED, 0, req.quantity(), List.of());
                }
                if (!tryReserve(taker, book.quote, sim[1])) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, req.quantity(), List.of());
                }
                result = matchWithReserved(book, req.orderId(), req.userId(), req.side(), req.type(), req.priceTicks(), req.quantity(), stp, trades);
                appendWal(subWalLine(req, stp));
                listener = book.listener;
            } else {
                String resAsset = req.side() == Side.BUY ? book.quote : book.base;
                long resAmount = req.side() == Side.BUY ? req.priceTicks() * req.quantity() : req.quantity();
                if (!tryReserve(taker, resAsset, resAmount)) {
                    return new OrderResult(req.orderId(), OrderStatus.REJECTED, 0, req.quantity(), List.of());
                }
                result = matchWithReserved(book, req.orderId(), req.userId(), req.side(), req.type(), req.priceTicks(), req.quantity(), stp, trades);
                appendWal(subWalLine(req, stp));
                listener = book.listener;
            }
        } finally {
            book.lock.unlock();
        }

        if (listener != null && !trades.isEmpty()) {
            for (Trade tr : trades) {
                listener.accept(tr);
            }
        }
        return result;
    }

    private static String subWalLine(OrderRequest req, StpMode stp) {
        return "SUB\t" + enc(req.orderId()) + "\t" + enc(req.userId()) + "\t" + enc(req.symbol())
                + "\t" + req.side().name() + "\t" + req.type().name()
                + "\t" + req.priceTicks() + "\t" + req.quantity() + "\t" + stp.name();
    }

    public boolean cancelOrder(String symbol, String orderId) {
        SymbolBook book = books.get(symbol);
        if (book == null) {
            return false;
        }
        book.lock.lock();
        try {
            RestingOrder ord = book.orderIndex.get(orderId);
            if (ord == null) {
                return false;
            }
            book.removeResting(ord);
            unreserveOrderLocked(book, ord);
            appendWal("CAN\t" + enc(symbol) + "\t" + enc(orderId));
            return true;
        } finally {
            book.lock.unlock();
        }
    }

    public OrderResult modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        SymbolBook book = books.get(symbol);
        if (book == null || newPriceTicks <= 0 || newQuantity <= 0) {
            return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
        }

        List<Trade> trades = new ArrayList<>();
        OrderResult result;
        Consumer<Trade> listener;

        book.lock.lock();
        try {
            RestingOrder ord = book.orderIndex.get(orderId);
            if (ord == null) {
                return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
            }

            if (newPriceTicks == ord.priceTicks && newQuantity <= ord.remaining) {
                long delta = ord.remaining - newQuantity;
                if (delta > 0) {
                    PriceLevel lvl = book.sameBook(ord.side).get(ord.priceTicks);
                    ord.remaining = newQuantity;
                    lvl.totalQuantity -= delta;
                    Account acc = getOrCreateAccount(ord.userId);
                    if (ord.side == Side.BUY) {
                        releaseReserve(acc, book.quote, delta * ord.priceTicks);
                    } else {
                        releaseReserve(acc, book.base, delta);
                    }
                }
                appendWal("MOD\t" + enc(symbol) + "\t" + enc(orderId) + "\t" + newPriceTicks + "\t" + newQuantity);
                return new OrderResult(orderId, OrderStatus.OPEN, 0, newQuantity, List.of());
            }

            // Price change or quantity increase: adjust reserve atomically (keeping old order on failure).
            Account acc = getOrCreateAccount(ord.userId);
            long oldReserve = ord.side == Side.BUY ? ord.remaining * ord.priceTicks : ord.remaining;
            long newReserve = ord.side == Side.BUY ? newQuantity * newPriceTicks : newQuantity;
            String resAsset = ord.side == Side.BUY ? book.quote : book.base;

            acc.lock.lock();
            try {
                long[] bal = acc.getOrCreate(resAsset);
                long diff = newReserve - oldReserve;
                if (diff > 0 && bal[0] < diff) {
                    return new OrderResult(orderId, OrderStatus.REJECTED, 0, ord.remaining, List.of());
                }
                bal[0] -= diff;
                bal[1] += diff;
            } finally {
                acc.lock.unlock();
            }

            book.removeResting(ord);
            result = matchWithReserved(
                    book, orderId, ord.userId, ord.side, OrderType.LIMIT, newPriceTicks, newQuantity, ord.stpMode, trades
            );
            appendWal("MOD\t" + enc(symbol) + "\t" + enc(orderId) + "\t" + newPriceTicks + "\t" + newQuantity);
            listener = book.listener;
        } finally {
            book.lock.unlock();
        }

        if (listener != null && !trades.isEmpty()) {
            for (Trade tr : trades) {
                listener.accept(tr);
            }
        }
        return result;
    }

    public OrderBookSnapshot getOrderBook(String symbol, int depth) {
        SymbolBook book = books.get(symbol);
        if (book == null || depth <= 0) {
            return new OrderBookSnapshot(symbol, List.of(), List.of());
        }
        book.lock.lock();
        try {
            List<BookLevel> bids = new ArrayList<>();
            for (PriceLevel lvl : book.bids.values()) {
                if (bids.size() >= depth) {
                    break;
                }
                bids.add(new BookLevel(lvl.priceTicks, lvl.totalQuantity, lvl.orderCount));
            }
            List<BookLevel> asks = new ArrayList<>();
            for (PriceLevel lvl : book.asks.values()) {
                if (asks.size() >= depth) {
                    break;
                }
                asks.add(new BookLevel(lvl.priceTicks, lvl.totalQuantity, lvl.orderCount));
            }
            return new OrderBookSnapshot(symbol, bids, asks);
        } finally {
            book.lock.unlock();
        }
    }

    public String getStateDigest() {
        List<String> symNames = new ArrayList<>(books.keySet());
        symNames.sort(String::compareTo);
        List<SymbolBook> lockedBooks = new ArrayList<>(symNames.size());
        for (String s : symNames) {
            SymbolBook b = books.get(s);
            b.lock.lock();
            lockedBooks.add(b);
        }
        try {
            List<String> userIds = new ArrayList<>(accounts.keySet());
            userIds.sort(String::compareTo);
            List<Account> lockedAccs = new ArrayList<>(userIds.size());
            for (String u : userIds) {
                Account a = accounts.get(u);
                a.lock.lock();
                lockedAccs.add(a);
            }
            try {
                MessageDigest md = MessageDigest.getInstance("SHA-256");
                for (Account a : lockedAccs) {
                    TreeMap<String, long[]> sortedBal = new TreeMap<>(a.balances);
                    for (Map.Entry<String, long[]> e : sortedBal.entrySet()) {
                        String line = "A|" + a.userId + "|" + e.getKey() + "|" + e.getValue()[0] + "|" + e.getValue()[1] + "\n";
                        md.update(line.getBytes(StandardCharsets.UTF_8));
                    }
                }
                for (SymbolBook b : lockedBooks) {
                    md.update(("S|" + b.symbol + "\n").getBytes(StandardCharsets.UTF_8));
                    for (PriceLevel lvl : b.bids.values()) {
                        for (RestingOrder o = lvl.head; o != null; o = o.next) {
                            String line = "B|" + o.priceTicks + "|" + o.orderId + "|" + o.userId + "|" + o.remaining + "\n";
                            md.update(line.getBytes(StandardCharsets.UTF_8));
                        }
                    }
                    for (PriceLevel lvl : b.asks.values()) {
                        for (RestingOrder o = lvl.head; o != null; o = o.next) {
                            String line = "K|" + o.priceTicks + "|" + o.orderId + "|" + o.userId + "|" + o.remaining + "\n";
                            md.update(line.getBytes(StandardCharsets.UTF_8));
                        }
                    }
                }
                byte[] digest = md.digest();
                StringBuilder hex = new StringBuilder(digest.length * 2);
                for (byte by : digest) {
                    hex.append(String.format("%02x", by));
                }
                return hex.toString();
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            } finally {
                for (int i = lockedAccs.size() - 1; i >= 0; i--) {
                    lockedAccs.get(i).lock.unlock();
                }
            }
        } finally {
            for (int i = lockedBooks.size() - 1; i >= 0; i--) {
                lockedBooks.get(i).lock.unlock();
            }
        }
    }

    @Override
    public void close() {
        synchronized (walLock) {
            if (walWriter != null) {
                try {
                    walWriter.flush();
                    walWriter.close();
                } catch (IOException ignored) {
                }
                walWriter = null;
            }
        }
    }
}
