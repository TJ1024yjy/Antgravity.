package exchange;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Fine-grained concurrent limit order book matching engine with deterministic WAL replay.
 *
 * Lock hierarchy (strictly deadlock-free):
 *   Level 1: SymbolOrderBook.lock (lexicographical order if multiple symbols locked)
 *   Level 2: AccountLedger.UserAccount.lock (lexicographical order if multiple users locked)
 *   Level 3: EngineWal.lock (leaf lock)
 *
 * Trade listeners are invoked holding ONLY the matching symbol's lock (never holding any global,
 * user account, or WAL lock), guaranteeing strict cross-symbol isolation.
 */
public class MatchingEngine implements AutoCloseable {

    private final ConcurrentHashMap<String, SymbolOrderBook> books = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Consumer<Trade>> listeners = new ConcurrentHashMap<>();
    private final AccountLedger ledger = new AccountLedger();
    private final EngineWal wal;
    private volatile boolean replaying;

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        if (walPath != null) {
            List<EngineWal.WalEntry> entries = EngineWal.readAll(walPath);
            this.wal = new EngineWal(walPath);
            if (!entries.isEmpty()) {
                this.replaying = true;
                try {
                    replay(entries);
                } finally {
                    this.replaying = false;
                }
            }
        } else {
            this.wal = null;
            this.replaying = false;
        }
    }

    private void replay(List<EngineWal.WalEntry> entries) {
        for (EngineWal.WalEntry entry : entries) {
            if (entry instanceof EngineWal.RegEntry r) {
                registerSymbolInternal(r.symbol());
            } else if (entry instanceof EngineWal.DepEntry d) {
                depositInternal(d.userId(), d.asset(), d.amount());
            } else if (entry instanceof EngineWal.OrdEntry o) {
                submitOrderInternal(o.request());
            } else if (entry instanceof EngineWal.CanEntry c) {
                cancelOrderInternal(c.symbol(), c.orderId());
            } else if (entry instanceof EngineWal.ModEntry m) {
                modifyOrderInternal(m.symbol(), m.orderId(), m.newPriceTicks(), m.newQuantity());
            }
        }
    }

    public void registerSymbol(String symbol) {
        registerSymbolInternal(symbol);
    }

    private void registerSymbolInternal(String symbol) {
        String[] pair = parseSymbol(symbol);
        if (pair == null) {
            throw new IllegalArgumentException("Invalid symbol format (expected BASE-QUOTE): " + symbol);
        }
        SymbolOrderBook created = new SymbolOrderBook(symbol, pair[0], pair[1]);
        created.listener = listeners.get(symbol);
        SymbolOrderBook existing = books.putIfAbsent(symbol, created);
        if (existing == null && !replaying && wal != null) {
            wal.appendRegister(symbol);
        }
    }

    public void setTradeListener(String symbol, Consumer<Trade> listener) {
        if (parseSymbol(symbol) == null) {
            throw new IllegalArgumentException("Invalid symbol format (expected BASE-QUOTE): " + symbol);
        }
        if (listener == null) {
            listeners.remove(symbol);
        } else {
            listeners.put(symbol, listener);
        }
        SymbolOrderBook book = books.get(symbol);
        if (book != null) {
            book.listener = listener;
        }
    }

    public void deposit(String userId, String asset, long amount) {
        depositInternal(userId, asset, amount);
    }

    private void depositInternal(String userId, String asset, long amount) {
        if (userId == null || userId.isEmpty() || asset == null || asset.isEmpty()) {
            throw new IllegalArgumentException("Invalid userId or asset");
        }
        if (amount < 0) {
            throw new IllegalArgumentException("Deposit amount must be non-negative: " + amount);
        }
        if (amount == 0) {
            return;
        }
        AccountLedger.UserAccount acc = ledger.getOrCreateAccount(userId);
        acc.lock.lock();
        try {
            acc.deposit(asset, amount);
            if (!replaying && wal != null) {
                wal.appendDeposit(userId, asset, amount);
            }
        } finally {
            acc.lock.unlock();
        }
    }

    public BalanceSnapshot getBalance(String userId, String asset) {
        return ledger.getBalance(userId, asset);
    }

    public OrderResult submitOrder(OrderRequest req) {
        return submitOrderInternal(req);
    }

    private OrderResult submitOrderInternal(OrderRequest req) {
        if (req == null) {
            return rejected(null, 0);
        }
        String orderId = req.orderId();
        String userId = req.userId();
        String symbol = req.symbol();
        Side side = req.side();
        OrderType type = req.type();
        long priceTicks = req.priceTicks();
        long quantity = req.quantity();
        StpMode stpMode = req.stpMode() == null ? StpMode.NONE : req.stpMode();

        if (orderId == null || orderId.isEmpty()
                || userId == null || userId.isEmpty()
                || symbol == null || side == null || type == null
                || quantity <= 0) {
            return rejected(orderId, Math.max(0, quantity));
        }
        if (type != OrderType.MARKET && priceTicks <= 0) {
            return rejected(orderId, quantity);
        }

        SymbolOrderBook book = getOrCreateBook(symbol);
        if (book == null) {
            return rejected(orderId, quantity);
        }

        book.lock.lock();
        try {
            if (book.containsOrder(orderId)) {
                return rejected(orderId, quantity);
            }

            // Pre-checks that must not mutate book or balances on rejection
            if (type == OrderType.POST_ONLY && book.wouldCross(side, priceTicks)) {
                return rejected(orderId, quantity);
            }
            if (type == OrderType.FOK && !book.canFullyFill(side, priceTicks, quantity, userId, stpMode)) {
                return rejected(orderId, quantity);
            }

            String reserveAsset = side == Side.BUY ? book.quoteAsset : book.baseAsset;
            long reserveAmount;
            if (type == OrderType.MARKET && side == Side.BUY) {
                SymbolOrderBook.MarketBuyPlan plan = book.planMarketBuy(quantity, userId, stpMode);
                if (plan.overflow) {
                    return rejected(orderId, quantity);
                }
                reserveAmount = plan.totalCost;
                if (reserveAmount == 0 && !plan.willMutate) {
                    return new OrderResult(orderId, OrderStatus.CANCELED, 0, quantity, List.of());
                }
            } else if (side == Side.BUY) {
                try {
                    reserveAmount = Math.multiplyExact(priceTicks, quantity);
                } catch (ArithmeticException ex) {
                    return rejected(orderId, quantity);
                }
            } else {
                reserveAmount = quantity;
            }

            // Atomically validate/reserve taker funds and append WAL under taker account lock
            AccountLedger.UserAccount takerAcc = ledger.getOrCreateAccount(userId);
            takerAcc.lock.lock();
            try {
                if (reserveAmount > 0 && !takerAcc.tryReserve(reserveAsset, reserveAmount)) {
                    return rejected(orderId, quantity);
                }
                if (!replaying && wal != null) {
                    wal.appendSubmit(orderId, userId, symbol, side, type, priceTicks, quantity, stpMode);
                }
            } finally {
                takerAcc.lock.unlock();
            }

            return executeMatchedOrderLocked(book, orderId, userId, side, type, priceTicks, quantity, stpMode, reserveAmount);
        } finally {
            book.lock.unlock();
        }
    }

    public boolean cancelOrder(String symbol, String orderId) {
        return cancelOrderInternal(symbol, orderId);
    }

    private boolean cancelOrderInternal(String symbol, String orderId) {
        if (symbol == null || orderId == null) {
            return false;
        }
        SymbolOrderBook book = books.get(symbol);
        if (book == null) {
            return false;
        }
        book.lock.lock();
        try {
            SymbolOrderBook.OrderNode node = book.getOrder(orderId);
            if (node == null) {
                return false;
            }
            book.removeRestingOrder(node);
            String reserveAsset = node.side == Side.BUY ? book.quoteAsset : book.baseAsset;
            AccountLedger.UserAccount acc = ledger.getOrCreateAccount(node.userId);
            acc.lock.lock();
            try {
                acc.unreserve(reserveAsset, node.reservedAmount);
                if (!replaying && wal != null) {
                    wal.appendCancel(symbol, orderId);
                }
            } finally {
                acc.lock.unlock();
            }
            return true;
        } finally {
            book.lock.unlock();
        }
    }

    public OrderResult modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        return modifyOrderInternal(symbol, orderId, newPriceTicks, newQuantity);
    }

    private OrderResult modifyOrderInternal(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        if (symbol == null || orderId == null || newPriceTicks <= 0 || newQuantity <= 0) {
            return rejected(orderId, 0);
        }
        SymbolOrderBook book = books.get(symbol);
        if (book == null) {
            return rejected(orderId, 0);
        }
        book.lock.lock();
        try {
            SymbolOrderBook.OrderNode existing = book.getOrder(orderId);
            if (existing == null) {
                return rejected(orderId, 0);
            }
            if (newPriceTicks == existing.priceTicks && newQuantity == existing.remaining) {
                return new OrderResult(orderId, OrderStatus.OPEN, 0, existing.remaining, List.of());
            }

            Side side = existing.side;
            String userId = existing.userId;
            StpMode stpMode = existing.stpMode;
            String reserveAsset = side == Side.BUY ? book.quoteAsset : book.baseAsset;

            // Same price and strictly smaller quantity: preserve exact FIFO position and release excess reserve
            if (newPriceTicks == existing.priceTicks && newQuantity < existing.remaining) {
                long newReserved = side == Side.BUY ? Math.multiplyExact(newPriceTicks, newQuantity) : newQuantity;
                long release = existing.reservedAmount - newReserved;
                AccountLedger.UserAccount acc = ledger.getOrCreateAccount(userId);
                acc.lock.lock();
                try {
                    acc.unreserve(reserveAsset, release);
                    if (!replaying && wal != null) {
                        wal.appendModify(symbol, orderId, newPriceTicks, newQuantity);
                    }
                } finally {
                    acc.lock.unlock();
                }
                book.reduceOrderInPlace(existing, newQuantity, newReserved);
                return new OrderResult(orderId, OrderStatus.OPEN, 0, newQuantity, List.of());
            }

            // Price change or quantity increase: lose FIFO priority, re-match, and re-queue remainder at tail
            long newReserved;
            if (side == Side.BUY) {
                try {
                    newReserved = Math.multiplyExact(newPriceTicks, newQuantity);
                } catch (ArithmeticException ex) {
                    return rejected(orderId, 0);
                }
            } else {
                newReserved = newQuantity;
            }

            long delta = newReserved - existing.reservedAmount;
            AccountLedger.UserAccount acc = ledger.getOrCreateAccount(userId);
            acc.lock.lock();
            try {
                if (delta > 0) {
                    if (!acc.tryReserve(reserveAsset, delta)) {
                        return rejected(orderId, 0);
                    }
                } else if (delta < 0) {
                    acc.unreserve(reserveAsset, -delta);
                }
                if (!replaying && wal != null) {
                    wal.appendModify(symbol, orderId, newPriceTicks, newQuantity);
                }
            } finally {
                acc.lock.unlock();
            }

            book.removeRestingOrder(existing);
            return executeMatchedOrderLocked(
                    book, orderId, userId, side, OrderType.LIMIT, newPriceTicks, newQuantity, stpMode, newReserved);
        } finally {
            book.lock.unlock();
        }
    }

    public OrderBookSnapshot getOrderBook(String symbol, int depth) {
        if (symbol == null || depth <= 0) {
            return new OrderBookSnapshot(symbol, List.of(), List.of());
        }
        SymbolOrderBook book = books.get(symbol);
        if (book == null) {
            return new OrderBookSnapshot(symbol, List.of(), List.of());
        }
        book.lock.lock();
        try {
            return book.snapshot(depth);
        } finally {
            book.lock.unlock();
        }
    }

    public String getStateDigest() {
        String[] symbols = books.keySet().toArray(new String[0]);
        Arrays.sort(symbols);
        List<SymbolOrderBook> lockedBooks = new ArrayList<>(symbols.length);
        StringBuilder sb = new StringBuilder(1024);
        try {
            for (String sym : symbols) {
                SymbolOrderBook book = books.get(sym);
                if (book != null) {
                    book.lock.lock();
                    lockedBooks.add(book);
                }
            }
            for (SymbolOrderBook book : lockedBooks) {
                book.appendDigest(sb);
            }
            ledger.appendAllDigestsLocked(sb);
        } finally {
            for (int i = lockedBooks.size() - 1; i >= 0; i--) {
                lockedBooks.get(i).lock.unlock();
            }
        }
        return sha256Hex(sb.toString());
    }

    @Override
    public void close() {
        if (wal != null) {
            wal.close();
        }
    }

    /**
     * Executes matching, balance settlement, resting/unreserving, and tradeListener callbacks.
     * Caller MUST hold book.lock and MUST NOT hold any user account or WAL lock.
     */
    private OrderResult executeMatchedOrderLocked(
            SymbolOrderBook book,
            String orderId,
            String userId,
            Side side,
            OrderType type,
            long priceTicks,
            long quantity,
            StpMode stpMode,
            long reservedAmount
    ) {
        String reserveAsset = side == Side.BUY ? book.quoteAsset : book.baseAsset;
        long rem = quantity;
        long remainingReserved = reservedAmount;
        boolean canceledByStpNewest = false;
        List<Trade> trades = null;

        if (type != OrderType.POST_ONLY) {
            TreeMap<Long, SymbolOrderBook.PriceLevel> contra = book.contraMap(side);
            while (rem > 0 && !contra.isEmpty()) {
                Map.Entry<Long, SymbolOrderBook.PriceLevel> bestEntry = contra.firstEntry();
                long makerPrice = bestEntry.getKey();
                if (type != OrderType.MARKET) {
                    boolean crosses = side == Side.BUY ? priceTicks >= makerPrice : priceTicks <= makerPrice;
                    if (!crosses) {
                        break;
                    }
                }
                SymbolOrderBook.PriceLevel level = bestEntry.getValue();
                SymbolOrderBook.OrderNode maker = level.head;
                while (rem > 0 && maker != null) {
                    SymbolOrderBook.OrderNode nextMaker = maker.next;
                    if (maker.userId.equals(userId)) {
                        if (stpMode == StpMode.CANCEL_NEWEST) {
                            canceledByStpNewest = true;
                            break;
                        }
                        if (stpMode == StpMode.CANCEL_OLDEST) {
                            book.removeRestingOrder(maker);
                            String makerReserveAsset = maker.side == Side.BUY ? book.quoteAsset : book.baseAsset;
                            ledger.unreserve(maker.userId, makerReserveAsset, maker.reservedAmount);
                            maker = nextMaker;
                            continue;
                        }
                    }

                    long fill = Math.min(rem, maker.remaining);
                    rem -= fill;
                    maker.remaining -= fill;
                    level.totalQuantity -= fill;

                    long makerReserveUsed = maker.side == Side.BUY
                            ? Math.multiplyExact(makerPrice, fill)
                            : fill;
                    maker.reservedAmount -= makerReserveUsed;

                    long buyerReservedPrice = side == Side.BUY
                            ? (type == OrderType.MARKET ? makerPrice : priceTicks)
                            : makerPrice;
                    long takerReserveUsed = side == Side.BUY
                            ? Math.multiplyExact(buyerReservedPrice, fill)
                            : fill;
                    remainingReserved -= takerReserveUsed;

                    if (maker.remaining == 0) {
                        assert maker.reservedAmount == 0 : "maker residual reserve";
                        book.removeRestingOrder(maker);
                    }

                    String buyOrd = side == Side.BUY ? orderId : maker.orderId;
                    String sellOrd = side == Side.SELL ? orderId : maker.orderId;
                    String buyerId = side == Side.BUY ? userId : maker.userId;
                    String sellerId = side == Side.SELL ? userId : maker.userId;

                    ledger.settleTrade(
                            buyerId,
                            sellerId,
                            book.baseAsset,
                            book.quoteAsset,
                            makerPrice,
                            buyerReservedPrice,
                            fill
                    );

                    Trade trade = new Trade(
                            book.nextTradeId(),
                            book.symbol,
                            buyOrd,
                            sellOrd,
                            buyerId,
                            sellerId,
                            makerPrice,
                            fill
                    );
                    if (trades == null) {
                        trades = new ArrayList<>(4);
                    }
                    trades.add(trade);
                    maker = nextMaker;
                }
                if (canceledByStpNewest) {
                    break;
                }
            }
        }

        assert type != OrderType.FOK || rem == 0 : "FOK did not fill completely";
        assert !(type == OrderType.MARKET && side == Side.BUY) || remainingReserved == 0 : "MARKET BUY reserve leak";

        boolean canRest = (type == OrderType.LIMIT || type == OrderType.POST_ONLY) && !canceledByStpNewest;
        if (rem > 0) {
            if (canRest) {
                assert remainingReserved == (side == Side.BUY ? Math.multiplyExact(priceTicks, rem) : rem)
                        : "resting order reserve mismatch";
                book.addRestingOrder(new SymbolOrderBook.OrderNode(
                        orderId, userId, side, stpMode, priceTicks, rem, remainingReserved));
            } else if (remainingReserved > 0) {
                ledger.unreserve(userId, reserveAsset, remainingReserved);
                remainingReserved = 0;
            }
        } else {
            assert remainingReserved == 0 : "non-zero reserve after full fill";
        }

        // Invoke tradeListener holding ONLY book.lock (no user account locks, no WAL lock)
        if (trades != null) {
            Consumer<Trade> listener = book.listener;
            if (listener != null) {
                for (Trade trade : trades) {
                    listener.accept(trade);
                }
            }
        }

        long filled = quantity - rem;
        OrderStatus status;
        if (rem == 0) {
            status = OrderStatus.FILLED;
        } else if (canRest) {
            status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
        } else {
            status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.CANCELED;
        }
        return new OrderResult(orderId, status, filled, rem, trades == null ? List.of() : List.copyOf(trades));
    }

    private SymbolOrderBook getOrCreateBook(String symbol) {
        if (symbol == null) {
            return null;
        }
        SymbolOrderBook book = books.get(symbol);
        if (book != null) {
            return book;
        }
        String[] pair = parseSymbol(symbol);
        if (pair == null) {
            return null;
        }
        return books.computeIfAbsent(symbol, s -> {
            SymbolOrderBook created = new SymbolOrderBook(s, pair[0], pair[1]);
            created.listener = listeners.get(s);
            return created;
        });
    }

    private static String[] parseSymbol(String symbol) {
        if (symbol == null) {
            return null;
        }
        int dash = symbol.indexOf('-');
        if (dash <= 0 || dash >= symbol.length() - 1) {
            return null;
        }
        String base = symbol.substring(0, dash);
        String quote = symbol.substring(dash + 1);
        if (base.isEmpty() || quote.isEmpty()) {
            return null;
        }
        return new String[]{base, quote};
    }

    private static OrderResult rejected(String orderId, long remainingQty) {
        return new OrderResult(orderId, OrderStatus.REJECTED, 0, remainingQty, List.of());
    }

    private static String sha256Hex(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            char[] hex = new char[digest.length * 2];
            final char[] digits = "0123456789abcdef".toCharArray();
            for (int i = 0; i < digest.length; i++) {
                int v = digest[i] & 0xFF;
                hex[i * 2] = digits[v >>> 4];
                hex[i * 2 + 1] = digits[v & 0x0F];
            }
            return new String(hex);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
