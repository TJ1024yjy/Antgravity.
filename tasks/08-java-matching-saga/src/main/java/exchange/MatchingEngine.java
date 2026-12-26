package exchange;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.zip.CRC32;

/**
 * Fine-grained concurrent limit order book matching engine with strict lock ordering,
 * exact balance accounting, STP, IOC/FOK/POST_ONLY/MARKET/LIMIT order types,
 * priority-preserving order modification, and deterministic CRC-protected WAL replay.
 *
 * <p>Lock hierarchy (strictly acyclic, deadlock-free):
 * <ol>
 *   <li>Level 1: At most one {@link SymbolBook#lock} (sorted order only in {@link #getStateDigest()}).</li>
 *   <li>Level 2: {@link UserAccount#lock} instances acquired in strict ascending {@code userId} order.</li>
 *   <li>Level 3: {@link WalWriter#lock} (leaf lock; never acquires any other lock).</li>
 * </ol>
 * Per-symbol trade listeners are invoked after Level 2 and Level 3 locks are released so a slow
 * listener on one symbol never stalls matching, balance operations, or WAL writes on other symbols.
 */
public class MatchingEngine implements AutoCloseable {
    private static final byte[] WAL_MAGIC = "EXWAL001".getBytes(StandardCharsets.US_ASCII);
    private static final byte OP_REGISTER_SYMBOL = 1;
    private static final byte OP_DEPOSIT = 2;
    private static final byte OP_SUBMIT = 3;
    private static final byte OP_CANCEL = 4;
    private static final byte OP_MODIFY = 5;
    private static final int MAX_WAL_RECORD_BYTES = 16 * 1024 * 1024;
    private static final int MAX_DEPOSIT_BYTES = 1 << 20;

    private static final Side[] SIDES = Side.values();
    private static final OrderType[] ORDER_TYPES = OrderType.values();
    private static final StpMode[] STP_MODES = StpMode.values();

    private static final class AssetBalance {
        long available;
        long reserved;
    }

    private static final class UserAccount {
        final String userId;
        final ReentrantLock lock = new ReentrantLock();
        final HashMap<String, AssetBalance> assets = new HashMap<>();

        UserAccount(String userId) {
            this.userId = userId;
        }

        AssetBalance getOrCreate(String asset) {
            AssetBalance bal = assets.get(asset);
            if (bal == null) {
                bal = new AssetBalance();
                assets.put(asset, bal);
            }
            return bal;
        }

        AssetBalance get(String asset) {
            return assets.get(asset);
        }
    }

    private static final class OrderNode {
        final String orderId;
        final String userId;
        final Side side;
        final StpMode stpMode;
        final long priceTicks;
        long remaining;
        PriceLevel level;
        OrderNode prev;
        OrderNode next;

        OrderNode(String orderId, String userId, Side side, StpMode stpMode, long priceTicks, long remaining) {
            this.orderId = orderId;
            this.userId = userId;
            this.side = side;
            this.stpMode = stpMode;
            this.priceTicks = priceTicks;
            this.remaining = remaining;
        }
    }

    private static final class PriceLevel {
        final long priceTicks;
        OrderNode head;
        OrderNode tail;
        long totalQuantity;
        int orderCount;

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
            totalQuantity += node.remaining;
            orderCount++;
        }

        void remove(OrderNode node) {
            OrderNode p = node.prev;
            OrderNode n = node.next;
            if (p != null) {
                p.next = n;
            } else {
                head = n;
            }
            if (n != null) {
                n.prev = p;
            } else {
                tail = p;
            }
            node.prev = null;
            node.next = null;
            node.level = null;
            totalQuantity -= node.remaining;
            orderCount--;
        }
    }

    private static final class SymbolBook {
        final String symbol;
        final String baseAsset;
        final String quoteAsset;
        final ReentrantLock lock = new ReentrantLock();
        final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Comparator.reverseOrder());
        final TreeMap<Long, PriceLevel> asks = new TreeMap<>();
        final HashMap<String, OrderNode> orderIndex = new HashMap<>();
        volatile Consumer<Trade> tradeListener;
        boolean walLogged;

        long tradeCount;
        BigInteger totalBaseVolume = BigInteger.ZERO;
        BigInteger totalQuoteVolume = BigInteger.ZERO;
        long tradeHashA = 0x9E3779B97F4A7C15L;
        long tradeHashB = 0xBF58476D1CE4E5B9L;

        SymbolBook(String symbol, String baseAsset, String quoteAsset) {
            this.symbol = symbol;
            this.baseAsset = baseAsset;
            this.quoteAsset = quoteAsset;
        }

        TreeMap<Long, PriceLevel> oppositeSide(Side side) {
            return side == Side.BUY ? asks : bids;
        }

        TreeMap<Long, PriceLevel> ownSide(Side side) {
            return side == Side.BUY ? bids : asks;
        }

        void addResting(OrderNode node) {
            TreeMap<Long, PriceLevel> sideMap = ownSide(node.side);
            PriceLevel lvl = sideMap.get(node.priceTicks);
            if (lvl == null) {
                lvl = new PriceLevel(node.priceTicks);
                sideMap.put(node.priceTicks, lvl);
            }
            lvl.addLast(node);
            orderIndex.put(node.orderId, node);
        }

        void removeNode(OrderNode node) {
            PriceLevel lvl = node.level;
            lvl.remove(node);
            if (lvl.orderCount == 0) {
                ownSide(node.side).remove(lvl.priceTicks);
            }
            orderIndex.remove(node.orderId);
        }

        void recordTradeStats(Trade tr) {
            tradeCount++;
            BigInteger qty = BigInteger.valueOf(tr.quantity());
            totalBaseVolume = totalBaseVolume.add(qty);
            totalQuoteVolume = totalQuoteVolume.add(BigInteger.valueOf(tr.priceTicks()).multiply(qty));
            long h = 0x517cc1b727220a95L;
            h = mixString(h, tr.buyOrderId());
            h = mixString(h, tr.sellOrderId());
            h = mixString(h, tr.buyerId());
            h = mixString(h, tr.sellerId());
            h = mix64(h ^ tr.priceTicks());
            h = mix64(h ^ tr.quantity());
            tradeHashA = mix64(tradeHashA ^ h);
            tradeHashB = mix64(Long.rotateLeft(tradeHashB, 17) + h);
        }

        private static long mixString(long h, String s) {
            h = mix64(h ^ s.length());
            for (int i = 0; i < s.length(); i++) {
                h = mix64(Long.rotateLeft(h, 5) ^ s.charAt(i));
            }
            return h;
        }
    }

    private record PlannedFill(OrderNode maker, long fillQty) {}

    private static final class WalWriter implements AutoCloseable {
        private final ReentrantLock lock = new ReentrantLock();
        private final FileChannel channel;
        private final CRC32 crc = new CRC32();
        private ByteBuffer buf = ByteBuffer.allocate(4096);
        private boolean closed;

        WalWriter(FileChannel channel) {
            this.channel = channel;
        }

        void appendRegisterSymbol(String symbol) {
            byte[] symBytes = utf8(symbol);
            int payloadLen = 1 + 4 + symBytes.length;
            lock.lock();
            try {
                checkOpen();
                prepareFrame(payloadLen);
                buf.put(OP_REGISTER_SYMBOL);
                putBytes(symBytes);
                finishAndWrite(payloadLen);
            } finally {
                lock.unlock();
            }
        }

        void appendDeposit(String userId, String asset, long amount) {
            byte[] userBytes = utf8(userId);
            byte[] assetBytes = utf8(asset);
            int payloadLen = 1 + (4 + userBytes.length) + (4 + assetBytes.length) + 8;
            lock.lock();
            try {
                checkOpen();
                prepareFrame(payloadLen);
                buf.put(OP_DEPOSIT);
                putBytes(userBytes);
                putBytes(assetBytes);
                buf.putLong(amount);
                finishAndWrite(payloadLen);
            } finally {
                lock.unlock();
            }
        }

        void appendSubmit(OrderRequest req, StpMode stpMode) {
            byte[] orderBytes = utf8(req.orderId());
            byte[] userBytes = utf8(req.userId());
            byte[] symBytes = utf8(req.symbol());
            int payloadLen = 1
                    + (4 + orderBytes.length)
                    + (4 + userBytes.length)
                    + (4 + symBytes.length)
                    + 3 + 8 + 8;
            lock.lock();
            try {
                checkOpen();
                prepareFrame(payloadLen);
                buf.put(OP_SUBMIT);
                putBytes(orderBytes);
                putBytes(userBytes);
                putBytes(symBytes);
                buf.put((byte) req.side().ordinal());
                buf.put((byte) req.type().ordinal());
                buf.put((byte) stpMode.ordinal());
                buf.putLong(req.priceTicks());
                buf.putLong(req.quantity());
                finishAndWrite(payloadLen);
            } finally {
                lock.unlock();
            }
        }

        void appendCancel(String symbol, String orderId) {
            byte[] symBytes = utf8(symbol);
            byte[] orderBytes = utf8(orderId);
            int payloadLen = 1 + (4 + symBytes.length) + (4 + orderBytes.length);
            lock.lock();
            try {
                checkOpen();
                prepareFrame(payloadLen);
                buf.put(OP_CANCEL);
                putBytes(symBytes);
                putBytes(orderBytes);
                finishAndWrite(payloadLen);
            } finally {
                lock.unlock();
            }
        }

        void appendModify(String symbol, String orderId, long newPriceTicks, long newQuantity) {
            byte[] symBytes = utf8(symbol);
            byte[] orderBytes = utf8(orderId);
            int payloadLen = 1 + (4 + symBytes.length) + (4 + orderBytes.length) + 8 + 8;
            lock.lock();
            try {
                checkOpen();
                prepareFrame(payloadLen);
                buf.put(OP_MODIFY);
                putBytes(symBytes);
                putBytes(orderBytes);
                buf.putLong(newPriceTicks);
                buf.putLong(newQuantity);
                finishAndWrite(payloadLen);
            } finally {
                lock.unlock();
            }
        }

        private void checkOpen() {
            if (closed) {
                throw new IllegalStateException("MatchingEngine WAL is closed");
            }
        }

        private void prepareFrame(int payloadLen) {
            int frameLen = 8 + payloadLen;
            if (buf.capacity() < frameLen) {
                int newCap = buf.capacity();
                while (newCap < frameLen) {
                    newCap <<= 1;
                }
                buf = ByteBuffer.allocate(newCap);
            }
            buf.clear();
            buf.putInt(payloadLen);
            buf.putInt(0); // CRC placeholder
        }

        private void putBytes(byte[] bytes) {
            buf.putInt(bytes.length);
            buf.put(bytes);
        }

        private void finishAndWrite(int payloadLen) {
            crc.reset();
            crc.update(buf.array(), 8, payloadLen);
            buf.putInt(4, (int) crc.getValue());
            buf.flip();
            try {
                while (buf.hasRemaining()) {
                    channel.write(buf);
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to write WAL record", e);
            }
        }

        @Override
        public void close() {
            lock.lock();
            try {
                if (closed) {
                    return;
                }
                closed = true;
                try {
                    channel.force(true);
                } finally {
                    channel.close();
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to close WAL", e);
            } finally {
                lock.unlock();
            }
        }
    }

    private final ConcurrentHashMap<String, UserAccount> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, SymbolBook> books = new ConcurrentHashMap<>();
    private final AtomicLong tradeSeq = new AtomicLong(0);
    private volatile WalWriter wal;

    public MatchingEngine() {
        this(null);
    }

    public MatchingEngine(Path walPath) {
        if (walPath != null) {
            initWalAndReplay(walPath);
        }
    }

    private void initWalAndReplay(Path walPath) {
        try {
            Path parent = walPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            FileChannel ch = FileChannel.open(
                    walPath,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE
            );
            try {
                long fileSize = ch.size();
                if (fileSize == 0) {
                    writeMagic(ch);
                } else {
                    long validEnd = replayChannel(ch, fileSize);
                    if (validEnd < fileSize) {
                        ch.truncate(validEnd);
                    }
                    if (validEnd == 0) {
                        ch.position(0);
                        writeMagic(ch);
                    } else {
                        ch.position(validEnd);
                    }
                }
                this.wal = new WalWriter(ch);
            } catch (Throwable t) {
                try {
                    ch.close();
                } catch (IOException suppressed) {
                    t.addSuppressed(suppressed);
                }
                throw t;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to initialize WAL at " + walPath, e);
        }
    }

    private static void writeMagic(FileChannel ch) throws IOException {
        ByteBuffer magic = ByteBuffer.wrap(WAL_MAGIC);
        while (magic.hasRemaining()) {
            ch.write(magic);
        }
    }

    private long replayChannel(FileChannel ch, long fileSize) throws IOException {
        if (fileSize < WAL_MAGIC.length) {
            return 0;
        }
        ch.position(0);
        ByteBuffer magicBuf = ByteBuffer.allocate(WAL_MAGIC.length);
        if (!readFully(ch, magicBuf) || !Arrays.equals(magicBuf.array(), WAL_MAGIC)) {
            return 0;
        }

        long validOffset = WAL_MAGIC.length;
        ByteBuffer headerBuf = ByteBuffer.allocate(8);
        CRC32 crc = new CRC32();
        while (validOffset + 8 <= fileSize) {
            headerBuf.clear();
            if (!readFully(ch, headerBuf)) {
                break;
            }
            headerBuf.flip();
            int payloadLen = headerBuf.getInt();
            int expectedCrc = headerBuf.getInt();
            if (payloadLen <= 0 || payloadLen > MAX_WAL_RECORD_BYTES || validOffset + 8L + payloadLen > fileSize) {
                break;
            }
            ByteBuffer payload = ByteBuffer.allocate(payloadLen);
            if (!readFully(ch, payload)) {
                break;
            }
            crc.reset();
            crc.update(payload.array(), 0, payloadLen);
            if ((int) crc.getValue() != expectedCrc) {
                break;
            }
            payload.flip();
            if (!applyWalRecord(payload)) {
                break;
            }
            validOffset += 8L + payloadLen;
        }
        return validOffset;
    }

    private boolean applyWalRecord(ByteBuffer p) {
        if (!p.hasRemaining()) {
            return false;
        }
        byte op = p.get();
        switch (op) {
            case OP_REGISTER_SYMBOL -> {
                String symbol = readString(p);
                if (symbol == null || !isValidSymbol(symbol) || p.hasRemaining()) {
                    return false;
                }
                SymbolBook book = getOrCreateBook(symbol);
                book.walLogged = true;
                return true;
            }
            case OP_DEPOSIT -> {
                String userId = readString(p);
                String asset = readString(p);
                if (userId == null || userId.isEmpty() || asset == null || asset.isEmpty() || p.remaining() != 8) {
                    return false;
                }
                long amount = p.getLong();
                if (amount < 0) {
                    return false;
                }
                depositInternal(userId, asset, amount, false);
                return true;
            }
            case OP_SUBMIT -> {
                String orderId = readString(p);
                String userId = readString(p);
                String symbol = readString(p);
                if (orderId == null || userId == null || symbol == null || !isValidSymbol(symbol) || p.remaining() != 19) {
                    return false;
                }
                int sideOrd = Byte.toUnsignedInt(p.get());
                int typeOrd = Byte.toUnsignedInt(p.get());
                int stpOrd = Byte.toUnsignedInt(p.get());
                if (sideOrd >= SIDES.length || typeOrd >= ORDER_TYPES.length || stpOrd >= STP_MODES.length) {
                    return false;
                }
                long priceTicks = p.getLong();
                long quantity = p.getLong();
                submitOrderInternal(new OrderRequest(
                        orderId, userId, symbol, SIDES[sideOrd], ORDER_TYPES[typeOrd],
                        priceTicks, quantity, STP_MODES[stpOrd]), false);
                return true;
            }
            case OP_CANCEL -> {
                String symbol = readString(p);
                String orderId = readString(p);
                if (symbol == null || orderId == null || p.hasRemaining()) {
                    return false;
                }
                cancelOrderInternal(symbol, orderId, false);
                return true;
            }
            case OP_MODIFY -> {
                String symbol = readString(p);
                String orderId = readString(p);
                if (symbol == null || orderId == null || p.remaining() != 16) {
                    return false;
                }
                long newPriceTicks = p.getLong();
                long newQuantity = p.getLong();
                modifyOrderInternal(symbol, orderId, newPriceTicks, newQuantity, false);
                return true;
            }
            default -> {
                return false;
            }
        }
    }

    private static boolean readFully(FileChannel ch, ByteBuffer dst) throws IOException {
        while (dst.hasRemaining()) {
            int n = ch.read(dst);
            if (n < 0) {
                return false;
            }
        }
        return true;
    }

    private static String readString(ByteBuffer p) {
        if (p.remaining() < 4) {
            return null;
        }
        int len = p.getInt();
        if (len < 0 || len > p.remaining() || len > MAX_DEPOSIT_BYTES) {
            return null;
        }
        byte[] bytes = new byte[len];
        p.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    public void registerSymbol(String symbol) {
        SymbolBook book = getOrCreateBook(symbol);
        WalWriter activeWal = this.wal;
        if (activeWal == null) {
            book.lock.lock();
            try {
                book.walLogged = true;
            } finally {
                book.lock.unlock();
            }
            return;
        }
        book.lock.lock();
        try {
            if (!book.walLogged) {
                activeWal.appendRegisterSymbol(symbol);
                book.walLogged = true;
            }
        } finally {
            book.lock.unlock();
        }
    }

    public void setTradeListener(String symbol, Consumer<Trade> listener) {
        SymbolBook book = getOrCreateBook(symbol);
        book.tradeListener = listener;
    }

    public void deposit(String userId, String asset, long amount) {
        depositInternal(userId, asset, amount, true);
    }

    private void depositInternal(String userId, String asset, long amount, boolean logWal) {
        if (userId == null || userId.isEmpty() || asset == null || asset.isEmpty()) {
            throw new IllegalArgumentException("userId and asset must be non-empty");
        }
        if (amount < 0) {
            throw new IllegalArgumentException("deposit amount must be non-negative: " + amount);
        }
        if (amount == 0) {
            return;
        }
        UserAccount acc = getOrCreateAccount(userId);
        WalWriter activeWal = logWal ? this.wal : null;
        acc.lock.lock();
        try {
            AssetBalance bal = acc.getOrCreate(asset);
            long next = Math.addExact(bal.available, amount);
            bal.available = next;
            if (activeWal != null) {
                activeWal.appendDeposit(userId, asset, amount);
            }
        } finally {
            acc.lock.unlock();
        }
    }

    public BalanceSnapshot getBalance(String userId, String asset) {
        if (userId == null || asset == null) {
            return new BalanceSnapshot(0, 0);
        }
        UserAccount acc = accounts.get(userId);
        if (acc == null) {
            return new BalanceSnapshot(0, 0);
        }
        acc.lock.lock();
        try {
            AssetBalance bal = acc.get(asset);
            return bal == null ? new BalanceSnapshot(0, 0) : new BalanceSnapshot(bal.available, bal.reserved);
        } finally {
            acc.lock.unlock();
        }
    }

    public OrderResult submitOrder(OrderRequest req) {
        return submitOrderInternal(req, true);
    }

    private OrderResult submitOrderInternal(OrderRequest req, boolean logWal) {
        if (req == null || req.orderId() == null || req.orderId().isEmpty()
                || req.userId() == null || req.userId().isEmpty()
                || req.symbol() == null || req.side() == null || req.type() == null) {
            return rejected(req == null ? null : req.orderId());
        }
        if (req.quantity() <= 0) {
            return rejected(req.orderId());
        }
        if (req.type() != OrderType.MARKET && req.priceTicks() <= 0) {
            return rejected(req.orderId());
        }
        StpMode stpMode = req.stpMode() == null ? StpMode.NONE : req.stpMode();
        long limitNotional = 0;
        if (req.side() == Side.BUY && req.type() != OrderType.MARKET) {
            try {
                limitNotional = Math.multiplyExact(req.priceTicks(), req.quantity());
            } catch (ArithmeticException e) {
                return rejected(req.orderId());
            }
        }

        SymbolBook book = getOrCreateBook(req.symbol());
        WalWriter activeWal = logWal ? this.wal : null;
        List<Trade> trades = null;
        OrderResult result;
        Consumer<Trade> listener = null;

        book.lock.lock();
        try {
            if (book.orderIndex.containsKey(req.orderId())) {
                return rejected(req.orderId());
            }

            if (activeWal != null && !book.walLogged) {
                activeWal.appendRegisterSymbol(book.symbol);
                book.walLogged = true;
            }

            if (req.type() == OrderType.POST_ONLY) {
                PriceLevel bestOpp = firstLevel(book.oppositeSide(req.side()));
                if (bestOpp != null && crosses(req.side(), req.priceTicks(), bestOpp.priceTicks)) {
                    return rejected(req.orderId());
                }
                long reqAmount = req.side() == Side.BUY ? limitNotional : req.quantity();
                String reqAsset = req.side() == Side.BUY ? book.quoteAsset : book.baseAsset;
                UserAccount taker = getOrCreateAccount(req.userId());
                taker.lock.lock();
                try {
                    AssetBalance bal = taker.get(reqAsset);
                    if (bal == null || bal.available < reqAmount) {
                        return rejected(req.orderId());
                    }
                    bal.available -= reqAmount;
                    bal.reserved += reqAmount;
                    book.addResting(new OrderNode(req.orderId(), req.userId(), req.side(), stpMode,
                            req.priceTicks(), req.quantity()));
                    if (activeWal != null) {
                        activeWal.appendSubmit(req, stpMode);
                    }
                } finally {
                    taker.lock.unlock();
                }
                return new OrderResult(req.orderId(), OrderStatus.OPEN, 0, req.quantity(), List.of());
            }

            // Plan matches under book lock before touching any account or book state.
            TreeMap<Long, PriceLevel> oppBook = book.oppositeSide(req.side());
            List<PlannedFill> fills = null;
            List<OrderNode> stpCancels = null;
            long rem = req.quantity();
            long marketCost = 0;
            boolean stoppedByStp = false;

            outer:
            for (PriceLevel lvl : oppBook.values()) {
                if (req.type() != OrderType.MARKET && !crosses(req.side(), req.priceTicks(), lvl.priceTicks)) {
                    break;
                }
                for (OrderNode maker = lvl.head; maker != null && rem > 0; maker = maker.next) {
                    if (maker.userId.equals(req.userId())) {
                        if (stpMode == StpMode.CANCEL_NEWEST) {
                            stoppedByStp = true;
                            break outer;
                        } else if (stpMode == StpMode.CANCEL_OLDEST) {
                            if (stpCancels == null) {
                                stpCancels = new ArrayList<>(2);
                            }
                            stpCancels.add(maker);
                            continue;
                        }
                    }
                    long fill = Math.min(rem, maker.remaining);
                    if (req.type() == OrderType.MARKET && req.side() == Side.BUY) {
                        try {
                            marketCost = Math.addExact(marketCost, Math.multiplyExact(maker.priceTicks, fill));
                        } catch (ArithmeticException e) {
                            return rejected(req.orderId());
                        }
                    }
                    if (fills == null) {
                        fills = new ArrayList<>(4);
                    }
                    fills.add(new PlannedFill(maker, fill));
                    rem -= fill;
                }
                if (rem == 0) {
                    break;
                }
            }

            if (req.type() == OrderType.FOK && rem > 0) {
                return rejected(req.orderId());
            }

            boolean postRemainder = req.type() == OrderType.LIMIT && rem > 0 && !stoppedByStp;
            long requiredAmount = req.side() == Side.BUY
                    ? (req.type() == OrderType.MARKET ? marketCost : limitNotional)
                    : req.quantity();
            String requiredAsset = req.side() == Side.BUY ? book.quoteAsset : book.baseAsset;
            boolean hasMutations = (fills != null && !fills.isEmpty())
                    || (stpCancels != null && !stpCancels.isEmpty())
                    || postRemainder;

            if (!hasMutations) {
                // E.g. IOC/MARKET on empty book or blocked immediately by CANCEL_NEWEST.
                // Still validate taker balance for non-MARKET BUY/SELL? For SELL or LIMIT/IOC BUY,
                // wait: spec says balance insufficient returns REJECTED, and MARKET BUY has cost 0.
                if (requiredAmount > 0) {
                    UserAccount taker = accounts.get(req.userId());
                    if (taker == null) {
                        return rejected(req.orderId());
                    }
                    taker.lock.lock();
                    try {
                        AssetBalance bal = taker.get(requiredAsset);
                        if (bal == null || bal.available < requiredAmount) {
                            return rejected(req.orderId());
                        }
                    } finally {
                        taker.lock.unlock();
                    }
                }
                return new OrderResult(req.orderId(), OrderStatus.CANCELED, 0, 0, List.of());
            }

            // Lock all involved accounts in strict ascending userId order.
            Object lockHandle = lockAccountsForExecution(req.userId(), fills, stpCancels);
            try {
                UserAccount taker = getAccountOrLocked(req.userId());
                if (requiredAmount > 0) {
                    AssetBalance takerBal = taker.get(requiredAsset);
                    if (takerBal == null || takerBal.available < requiredAmount) {
                        return rejected(req.orderId());
                    }
                    takerBal.available -= requiredAmount;
                    takerBal.reserved += requiredAmount;
                }

                // 1. Apply STP CANCEL_OLDEST removals and refunds.
                if (stpCancels != null) {
                    for (int i = 0; i < stpCancels.size(); i++) {
                        OrderNode canceled = stpCancels.get(i);
                        book.removeNode(canceled);
                        refundRestingOrder(book, taker, canceled);
                    }
                }

                // 2. Apply matched fills & settle atomically across taker and makers.
                if (fills != null) {
                    trades = new ArrayList<>(fills.size());
                    for (int i = 0; i < fills.size(); i++) {
                        PlannedFill pf = fills.get(i);
                        OrderNode maker = pf.maker;
                        long fillQty = pf.fillQty;
                        long execPrice = maker.priceTicks;

                        maker.remaining -= fillQty;
                        maker.level.totalQuantity -= fillQty;
                        if (maker.remaining == 0) {
                            book.removeNode(maker);
                        }

                        UserAccount makerAcc = accounts.get(maker.userId);
                        settleFill(book, req.side(), req.type(), req.priceTicks(), taker, makerAcc, execPrice, fillQty);

                        String buyOrd = req.side() == Side.BUY ? req.orderId() : maker.orderId;
                        String sellOrd = req.side() == Side.SELL ? req.orderId() : maker.orderId;
                        String buyer = req.side() == Side.BUY ? req.userId() : maker.userId;
                        String seller = req.side() == Side.SELL ? req.userId() : maker.userId;
                        Trade tr = new Trade(
                                "tr-" + tradeSeq.incrementAndGet(),
                                book.symbol,
                                buyOrd,
                                sellOrd,
                                buyer,
                                seller,
                                execPrice,
                                fillQty
                        );
                        book.recordTradeStats(tr);
                        trades.add(tr);
                    }
                }

                // 3. Post remainder or immediately unfreeze canceled remainder.
                long filled = req.quantity() - rem;
                long reportedRemaining;
                OrderStatus status;
                if (postRemainder) {
                    book.addResting(new OrderNode(req.orderId(), req.userId(), req.side(), stpMode,
                            req.priceTicks(), rem));
                    reportedRemaining = rem;
                    status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
                } else {
                    if (rem > 0 && req.type() != OrderType.MARKET) {
                        long refundAmount = req.side() == Side.BUY ? req.priceTicks() * rem : rem;
                        AssetBalance takerBal = taker.get(requiredAsset);
                        takerBal.reserved -= refundAmount;
                        takerBal.available += refundAmount;
                    } else if (rem > 0 && req.side() == Side.SELL) {
                        AssetBalance takerBal = taker.get(requiredAsset);
                        takerBal.reserved -= rem;
                        takerBal.available += rem;
                    }
                    reportedRemaining = 0;
                    if (rem == 0) {
                        status = OrderStatus.FILLED;
                    } else if (filled > 0) {
                        status = OrderStatus.PARTIAL;
                    } else {
                        status = OrderStatus.CANCELED;
                    }
                }

                // 4. Persist state-mutating command while holding Level 1 and Level 2 locks.
                if (activeWal != null) {
                    activeWal.appendSubmit(req, stpMode);
                }

                List<Trade> immutableTrades = trades == null ? List.of() : List.copyOf(trades);
                result = new OrderResult(req.orderId(), status, filled, reportedRemaining, immutableTrades);
            } finally {
                unlockAccounts(lockHandle);
            }

            // Fire per-symbol trade listener AFTER releasing account & WAL locks (only Level 1 held).
            listener = book.tradeListener;
            if (listener != null && trades != null) {
                for (int i = 0; i < trades.size(); i++) {
                    listener.accept(trades.get(i));
                }
            }
            return result;
        } finally {
            book.lock.unlock();
        }
    }

    public boolean cancelOrder(String symbol, String orderId) {
        return cancelOrderInternal(symbol, orderId, true);
    }

    private boolean cancelOrderInternal(String symbol, String orderId, boolean logWal) {
        if (symbol == null || orderId == null) {
            return false;
        }
        SymbolBook book = books.get(symbol);
        if (book == null) {
            return false;
        }
        WalWriter activeWal = logWal ? this.wal : null;
        book.lock.lock();
        try {
            OrderNode node = book.orderIndex.get(orderId);
            if (node == null) {
                return false;
            }
            book.removeNode(node);
            UserAccount owner = getOrCreateAccount(node.userId);
            owner.lock.lock();
            try {
                refundRestingOrder(book, owner, node);
                if (activeWal != null) {
                    activeWal.appendCancel(symbol, orderId);
                }
            } finally {
                owner.lock.unlock();
            }
            return true;
        } finally {
            book.lock.unlock();
        }
    }

    public OrderResult modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        return modifyOrderInternal(symbol, orderId, newPriceTicks, newQuantity, true);
    }

    private OrderResult modifyOrderInternal(String symbol, String orderId, long newPriceTicks, long newQuantity,
                                            boolean logWal) {
        if (symbol == null || orderId == null || newPriceTicks <= 0 || newQuantity <= 0) {
            return rejected(orderId);
        }
        SymbolBook book = books.get(symbol);
        if (book == null) {
            return rejected(orderId);
        }
        WalWriter activeWal = logWal ? this.wal : null;

        book.lock.lock();
        try {
            OrderNode existing = book.orderIndex.get(orderId);
            if (existing == null) {
                return rejected(orderId);
            }

            Side side = existing.side;
            long oldPrice = existing.priceTicks;
            long oldRemaining = existing.remaining;
            String reqAsset = side == Side.BUY ? book.quoteAsset : book.baseAsset;

            long oldLocked = side == Side.BUY ? oldPrice * oldRemaining : oldRemaining;
            long newRequired;
            try {
                newRequired = side == Side.BUY ? Math.multiplyExact(newPriceTicks, newQuantity) : newQuantity;
            } catch (ArithmeticException e) {
                return rejected(orderId);
            }

            // Case 1: Exact no-op preserves FIFO priority.
            if (newPriceTicks == oldPrice && newQuantity == oldRemaining) {
                return new OrderResult(orderId, OrderStatus.OPEN, 0, oldRemaining, List.of());
            }

            // Case 2: Reducing quantity at same price preserves original FIFO time priority.
            if (newPriceTicks == oldPrice && newQuantity < oldRemaining) {
                long delta = oldRemaining - newQuantity;
                long refund = side == Side.BUY ? oldPrice * delta : delta;
                UserAccount owner = getOrCreateAccount(existing.userId);
                owner.lock.lock();
                try {
                    existing.remaining = newQuantity;
                    existing.level.totalQuantity -= delta;
                    AssetBalance bal = owner.get(reqAsset);
                    bal.reserved -= refund;
                    bal.available += refund;
                    if (activeWal != null) {
                        activeWal.appendModify(symbol, orderId, newPriceTicks, newQuantity);
                    }
                } finally {
                    owner.lock.unlock();
                }
                return new OrderResult(orderId, OrderStatus.OPEN, 0, newQuantity, List.of());
            }

            // Case 3: Price change or quantity increase loses time priority and re-matches.
            StpMode stpMode = existing.stpMode;
            TreeMap<Long, PriceLevel> oppBook = book.oppositeSide(side);
            List<PlannedFill> fills = null;
            List<OrderNode> stpCancels = null;
            long rem = newQuantity;
            boolean stoppedByStp = false;

            outer:
            for (PriceLevel lvl : oppBook.values()) {
                if (!crosses(side, newPriceTicks, lvl.priceTicks)) {
                    break;
                }
                for (OrderNode maker = lvl.head; maker != null && rem > 0; maker = maker.next) {
                    if (maker.userId.equals(existing.userId)) {
                        if (stpMode == StpMode.CANCEL_NEWEST) {
                            stoppedByStp = true;
                            break outer;
                        } else if (stpMode == StpMode.CANCEL_OLDEST) {
                            if (stpCancels == null) {
                                stpCancels = new ArrayList<>(2);
                            }
                            stpCancels.add(maker);
                            continue;
                        }
                    }
                    long fill = Math.min(rem, maker.remaining);
                    if (fills == null) {
                        fills = new ArrayList<>(4);
                    }
                    fills.add(new PlannedFill(maker, fill));
                    rem -= fill;
                }
                if (rem == 0) {
                    break;
                }
            }

            List<Trade> trades = null;
            OrderResult result;
            Object lockHandle = lockAccountsForExecution(existing.userId, fills, stpCancels);
            try {
                UserAccount owner = getAccountOrLocked(existing.userId);
                AssetBalance ownerBal = owner.get(reqAsset);
                // Verify owner has sufficient additional funds before touching existing order or book.
                if (newRequired > oldLocked) {
                    long extraNeeded = newRequired - oldLocked;
                    if (ownerBal == null || ownerBal.available < extraNeeded) {
                        return rejected(orderId);
                    }
                }

                // Remove old order and atomically net reservation delta (overflow-safe).
                book.removeNode(existing);
                if (newRequired > oldLocked) {
                    long delta = newRequired - oldLocked;
                    ownerBal.available -= delta;
                    ownerBal.reserved += delta;
                } else if (oldLocked > newRequired) {
                    long delta = oldLocked - newRequired;
                    ownerBal.reserved -= delta;
                    ownerBal.available += delta;
                }

                if (stpCancels != null) {
                    for (int i = 0; i < stpCancels.size(); i++) {
                        OrderNode canceled = stpCancels.get(i);
                        book.removeNode(canceled);
                        refundRestingOrder(book, owner, canceled);
                    }
                }

                if (fills != null) {
                    trades = new ArrayList<>(fills.size());
                    for (int i = 0; i < fills.size(); i++) {
                        PlannedFill pf = fills.get(i);
                        OrderNode maker = pf.maker;
                        long fillQty = pf.fillQty;
                        long execPrice = maker.priceTicks;

                        maker.remaining -= fillQty;
                        maker.level.totalQuantity -= fillQty;
                        if (maker.remaining == 0) {
                            book.removeNode(maker);
                        }

                        UserAccount makerAcc = accounts.get(maker.userId);
                        settleFill(book, side, OrderType.LIMIT, newPriceTicks, owner, makerAcc, execPrice, fillQty);

                        String buyOrd = side == Side.BUY ? orderId : maker.orderId;
                        String sellOrd = side == Side.SELL ? orderId : maker.orderId;
                        String buyer = side == Side.BUY ? existing.userId : maker.userId;
                        String seller = side == Side.SELL ? existing.userId : maker.userId;
                        Trade tr = new Trade(
                                "tr-" + tradeSeq.incrementAndGet(),
                                book.symbol,
                                buyOrd,
                                sellOrd,
                                buyer,
                                seller,
                                execPrice,
                                fillQty
                        );
                        book.recordTradeStats(tr);
                        trades.add(tr);
                    }
                }

                long filled = newQuantity - rem;
                long reportedRemaining;
                OrderStatus status;
                if (rem > 0 && !stoppedByStp) {
                    book.addResting(new OrderNode(orderId, existing.userId, side, stpMode, newPriceTicks, rem));
                    reportedRemaining = rem;
                    status = filled > 0 ? OrderStatus.PARTIAL : OrderStatus.OPEN;
                } else {
                    if (rem > 0) {
                        long refundAmount = side == Side.BUY ? newPriceTicks * rem : rem;
                        ownerBal.reserved -= refundAmount;
                        ownerBal.available += refundAmount;
                    }
                    reportedRemaining = 0;
                    if (rem == 0) {
                        status = OrderStatus.FILLED;
                    } else if (filled > 0) {
                        status = OrderStatus.PARTIAL;
                    } else {
                        status = OrderStatus.CANCELED;
                    }
                }

                if (activeWal != null) {
                    activeWal.appendModify(symbol, orderId, newPriceTicks, newQuantity);
                }
                List<Trade> immutableTrades = trades == null ? List.of() : List.copyOf(trades);
                result = new OrderResult(orderId, status, filled, reportedRemaining, immutableTrades);
            } finally {
                unlockAccounts(lockHandle);
            }

            Consumer<Trade> listener = book.tradeListener;
            if (listener != null && trades != null) {
                for (int i = 0; i < trades.size(); i++) {
                    listener.accept(trades.get(i));
                }
            }
            return result;
        } finally {
            book.lock.unlock();
        }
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
            List<BookLevel> bidLevels = snapshotLevels(book.bids, depth);
            List<BookLevel> askLevels = snapshotLevels(book.asks, depth);
            return new OrderBookSnapshot(symbol, bidLevels, askLevels);
        } finally {
            book.lock.unlock();
        }
    }

    private static List<BookLevel> snapshotLevels(TreeMap<Long, PriceLevel> sideMap, int depth) {
        if (sideMap.isEmpty()) {
            return List.of();
        }
        int cap = Math.min(depth, sideMap.size());
        List<BookLevel> out = new ArrayList<>(cap);
        int count = 0;
        for (PriceLevel lvl : sideMap.values()) {
            out.add(new BookLevel(lvl.priceTicks, lvl.totalQuantity, lvl.orderCount));
            if (++count >= depth) {
                break;
            }
        }
        return List.copyOf(out);
    }

    public String getStateDigest() {
        List<String> sortedSymbols = new ArrayList<>(books.keySet());
        Collections.sort(sortedSymbols);
        List<SymbolBook> lockedBooks = new ArrayList<>(sortedSymbols.size());

        List<String> sortedUsers = new ArrayList<>(accounts.keySet());
        Collections.sort(sortedUsers);
        List<UserAccount> lockedAccounts = new ArrayList<>(sortedUsers.size());

        MessageDigest sha;
        try {
            sha = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }

        try {
            // Level 1: all symbols in strict sorted order.
            for (String sym : sortedSymbols) {
                SymbolBook book = books.get(sym);
                if (book != null) {
                    book.lock.lock();
                    lockedBooks.add(book);
                }
            }
            // Also include any user that appeared after initial keySet snapshot (sorted).
            sortedUsers = new ArrayList<>(accounts.keySet());
            Collections.sort(sortedUsers);
            // Level 2: all users in strict sorted order.
            for (String uid : sortedUsers) {
                UserAccount acc = accounts.get(uid);
                if (acc != null) {
                    acc.lock.lock();
                    lockedAccounts.add(acc);
                }
            }

            ByteBuffer longBuf = ByteBuffer.allocate(8);
            feedString(sha, "BOOKS");
            for (SymbolBook book : lockedBooks) {
                feedString(sha, book.symbol);
                feedLong(sha, longBuf, book.tradeCount);
                feedBytes(sha, book.totalBaseVolume.toByteArray());
                feedBytes(sha, book.totalQuoteVolume.toByteArray());
                feedLong(sha, longBuf, book.tradeHashA);
                feedLong(sha, longBuf, book.tradeHashB);
                feedSide(sha, longBuf, (byte) 0, book.bids);
                feedSide(sha, longBuf, (byte) 1, book.asks);
            }

            feedString(sha, "BALANCES");
            for (UserAccount acc : lockedAccounts) {
                if (acc.assets.isEmpty()) {
                    continue;
                }
                List<String> assetKeys = new ArrayList<>(acc.assets.keySet());
                Collections.sort(assetKeys);
                boolean headerWritten = false;
                for (String asset : assetKeys) {
                    AssetBalance bal = acc.assets.get(asset);
                    if (bal.available == 0 && bal.reserved == 0) {
                        continue;
                    }
                    if (!headerWritten) {
                        feedString(sha, acc.userId);
                        headerWritten = true;
                    }
                    feedString(sha, asset);
                    feedLong(sha, longBuf, bal.available);
                    feedLong(sha, longBuf, bal.reserved);
                }
            }
        } finally {
            for (int i = lockedAccounts.size() - 1; i >= 0; i--) {
                lockedAccounts.get(i).lock.unlock();
            }
            for (int i = lockedBooks.size() - 1; i >= 0; i--) {
                lockedBooks.get(i).lock.unlock();
            }
        }

        return HexFormat.of().formatHex(sha.digest());
    }

    private static void feedSide(MessageDigest sha, ByteBuffer longBuf, byte sideMarker,
                                 TreeMap<Long, PriceLevel> sideMap) {
        sha.update(sideMarker);
        feedLong(sha, longBuf, sideMap.size());
        for (PriceLevel lvl : sideMap.values()) {
            feedLong(sha, longBuf, lvl.priceTicks);
            feedLong(sha, longBuf, lvl.totalQuantity);
            feedLong(sha, longBuf, lvl.orderCount);
            for (OrderNode n = lvl.head; n != null; n = n.next) {
                feedString(sha, n.orderId);
                feedString(sha, n.userId);
                feedLong(sha, longBuf, n.remaining);
            }
        }
    }

    private static void feedString(MessageDigest sha, String s) {
        byte[] bytes = utf8(s);
        sha.update((byte) (bytes.length >>> 24));
        sha.update((byte) (bytes.length >>> 16));
        sha.update((byte) (bytes.length >>> 8));
        sha.update((byte) bytes.length);
        sha.update(bytes);
    }

    private static void feedBytes(MessageDigest sha, byte[] bytes) {
        sha.update((byte) (bytes.length >>> 24));
        sha.update((byte) (bytes.length >>> 16));
        sha.update((byte) (bytes.length >>> 8));
        sha.update((byte) bytes.length);
        sha.update(bytes);
    }

    private static void feedLong(MessageDigest sha, ByteBuffer longBuf, long value) {
        longBuf.clear();
        longBuf.putLong(value);
        sha.update(longBuf.array(), 0, 8);
    }

    private static void refundRestingOrder(SymbolBook book, UserAccount owner, OrderNode node) {
        if (node.side == Side.BUY) {
            AssetBalance quote = owner.getOrCreate(book.quoteAsset);
            long refund = node.priceTicks * node.remaining;
            quote.reserved -= refund;
            quote.available += refund;
        } else {
            AssetBalance base = owner.getOrCreate(book.baseAsset);
            base.reserved -= node.remaining;
            base.available += node.remaining;
        }
    }

    private static void settleFill(SymbolBook book, Side takerSide, OrderType takerType, long takerLimitPrice,
                                   UserAccount taker, UserAccount maker, long execPrice, long fillQty) {
        long tradeCost = execPrice * fillQty;
        if (takerSide == Side.BUY) {
            // Buyer is taker, seller is maker.
            AssetBalance buyerQuote = taker.getOrCreate(book.quoteAsset);
            AssetBalance buyerBase = taker.getOrCreate(book.baseAsset);
            AssetBalance sellerBase = maker.getOrCreate(book.baseAsset);
            AssetBalance sellerQuote = maker.getOrCreate(book.quoteAsset);

            if (takerType == OrderType.MARKET) {
                buyerQuote.reserved -= tradeCost;
            } else {
                long lockedForFill = takerLimitPrice * fillQty;
                long improvement = lockedForFill - tradeCost;
                buyerQuote.reserved -= lockedForFill;
                if (improvement > 0) {
                    buyerQuote.available += improvement;
                }
            }
            buyerBase.available += fillQty;
            sellerBase.reserved -= fillQty;
            sellerQuote.available += tradeCost;
        } else {
            // Seller is taker, buyer is maker (maker reserved at execPrice).
            AssetBalance sellerBase = taker.getOrCreate(book.baseAsset);
            AssetBalance sellerQuote = taker.getOrCreate(book.quoteAsset);
            AssetBalance buyerQuote = maker.getOrCreate(book.quoteAsset);
            AssetBalance buyerBase = maker.getOrCreate(book.baseAsset);

            sellerBase.reserved -= fillQty;
            sellerQuote.available += tradeCost;
            buyerQuote.reserved -= tradeCost;
            buyerBase.available += fillQty;
        }
    }

    /**
     * Acquires locks for {@code takerUserId} plus all distinct maker/STP-canceled users
     * in strict ascending {@code userId} order with fast zero-allocation paths for 1 or 2 users.
     */
    private Object lockAccountsForExecution(String takerUserId, List<PlannedFill> fills, List<OrderNode> stpCancels) {
        UserAccount taker = getOrCreateAccount(takerUserId);
        String singleOther = null;
        boolean needGeneral = false;

        if (fills != null) {
            for (int i = 0; i < fills.size(); i++) {
                String uid = fills.get(i).maker.userId;
                if (!uid.equals(takerUserId)) {
                    if (singleOther == null) {
                        singleOther = uid;
                    } else if (!singleOther.equals(uid)) {
                        needGeneral = true;
                        break;
                    }
                }
            }
        }
        if (!needGeneral && stpCancels != null) {
            for (int i = 0; i < stpCancels.size(); i++) {
                String uid = stpCancels.get(i).userId;
                if (!uid.equals(takerUserId)) {
                    if (singleOther == null) {
                        singleOther = uid;
                    } else if (!singleOther.equals(uid)) {
                        needGeneral = true;
                        break;
                    }
                }
            }
        }

        if (!needGeneral) {
            if (singleOther == null) {
                taker.lock.lock();
                return taker;
            }
            UserAccount other = getOrCreateAccount(singleOther);
            if (takerUserId.compareTo(singleOther) < 0) {
                taker.lock.lock();
                other.lock.lock();
                return new UserAccount[]{taker, other};
            } else {
                other.lock.lock();
                taker.lock.lock();
                return new UserAccount[]{other, taker};
            }
        }

        ArrayList<UserAccount> list = new ArrayList<>();
        list.add(taker);
        if (fills != null) {
            for (int i = 0; i < fills.size(); i++) {
                addUnique(list, getOrCreateAccount(fills.get(i).maker.userId));
            }
        }
        if (stpCancels != null) {
            for (int i = 0; i < stpCancels.size(); i++) {
                addUnique(list, getOrCreateAccount(stpCancels.get(i).userId));
            }
        }
        list.sort(Comparator.comparing(a -> a.userId));
        UserAccount[] arr = list.toArray(new UserAccount[0]);
        for (int i = 0; i < arr.length; i++) {
            arr[i].lock.lock();
        }
        return arr;
    }

    private static void addUnique(ArrayList<UserAccount> list, UserAccount acc) {
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i) == acc) {
                return;
            }
        }
        list.add(acc);
    }

    private static void unlockAccounts(Object handle) {
        if (handle instanceof UserAccount single) {
            single.lock.unlock();
        } else {
            UserAccount[] arr = (UserAccount[]) handle;
            for (int i = arr.length - 1; i >= 0; i--) {
                arr[i].lock.unlock();
            }
        }
    }

    private UserAccount getAccountOrLocked(String userId) {
        return accounts.get(userId);
    }

    private UserAccount getOrCreateAccount(String userId) {
        UserAccount acc = accounts.get(userId);
        if (acc == null) {
            acc = accounts.computeIfAbsent(userId, UserAccount::new);
        }
        return acc;
    }

    private static boolean isValidSymbol(String symbol) {
        if (symbol == null) {
            return false;
        }
        int dash = symbol.indexOf('-');
        return dash > 0 && dash < symbol.length() - 1 && symbol.indexOf('-', dash + 1) == -1;
    }

    private SymbolBook getOrCreateBook(String symbol) {
        if (symbol == null) {
            throw new IllegalArgumentException("symbol must not be null");
        }
        SymbolBook book = books.get(symbol);
        if (book != null) {
            return book;
        }
        if (!isValidSymbol(symbol)) {
            throw new IllegalArgumentException("Invalid symbol format (expected BASE-QUOTE): " + symbol);
        }
        int dash = symbol.indexOf('-');
        String base = symbol.substring(0, dash);
        String quote = symbol.substring(dash + 1);
        return books.computeIfAbsent(symbol, s -> new SymbolBook(s, base, quote));
    }

    private static PriceLevel firstLevel(TreeMap<Long, PriceLevel> sideMap) {
        Map.Entry<Long, PriceLevel> entry = sideMap.firstEntry();
        return entry == null ? null : entry.getValue();
    }

    private static boolean crosses(Side takerSide, long takerPrice, long makerPrice) {
        return takerSide == Side.BUY ? takerPrice >= makerPrice : takerPrice <= makerPrice;
    }

    private static OrderResult rejected(String orderId) {
        return new OrderResult(orderId, OrderStatus.REJECTED, 0, 0, List.of());
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    @Override
    public void close() {
        WalWriter activeWal = this.wal;
        if (activeWal != null) {
            this.wal = null;
            activeWal.close();
        }
    }
}
