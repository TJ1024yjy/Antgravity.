package exchange;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Per-symbol price-time priority limit order book with O(1) cancel and in-place modify.
 * Lock level: Level 1 (acquired before AccountLedger locks and EngineWal lock).
 */
final class SymbolOrderBook {

    static final class OrderNode {
        final String orderId;
        final String userId;
        final Side side;
        final StpMode stpMode;
        long priceTicks;
        long remaining;
        long reservedAmount;
        OrderNode prev;
        OrderNode next;
        PriceLevel level;

        OrderNode(
                String orderId,
                String userId,
                Side side,
                StpMode stpMode,
                long priceTicks,
                long remaining,
                long reservedAmount
        ) {
            this.orderId = orderId;
            this.userId = userId;
            this.side = side;
            this.stpMode = stpMode;
            this.priceTicks = priceTicks;
            this.remaining = remaining;
            this.reservedAmount = reservedAmount;
        }
    }

    static final class PriceLevel {
        final long priceTicks;
        OrderNode head;
        OrderNode tail;
        long totalQuantity;
        int orderCount;

        PriceLevel(long priceTicks) {
            this.priceTicks = priceTicks;
        }

        void addLast(OrderNode node) {
            node.prev = tail;
            node.next = null;
            node.level = this;
            if (tail == null) {
                head = node;
                tail = node;
            } else {
                tail.next = node;
                tail = node;
            }
            totalQuantity += node.remaining;
            orderCount++;
        }

        void remove(OrderNode node) {
            OrderNode p = node.prev;
            OrderNode n = node.next;
            if (p == null) {
                head = n;
            } else {
                p.next = n;
            }
            if (n == null) {
                tail = p;
            } else {
                n.prev = p;
            }
            node.prev = null;
            node.next = null;
            node.level = null;
            totalQuantity -= node.remaining;
            orderCount--;
            assert orderCount >= 0 && totalQuantity >= 0 : "corrupted price level";
        }

        boolean isEmpty() {
            return orderCount == 0;
        }
    }

    static final class MarketBuyPlan {
        final long totalCost;
        final boolean willMutate;
        final boolean overflow;

        MarketBuyPlan(long totalCost, boolean willMutate, boolean overflow) {
            this.totalCost = totalCost;
            this.willMutate = willMutate;
            this.overflow = overflow;
        }
    }

    final String symbol;
    final String baseAsset;
    final String quoteAsset;
    final ReentrantLock lock = new ReentrantLock();
    volatile Consumer<Trade> listener;

    final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Comparator.reverseOrder());
    final TreeMap<Long, PriceLevel> asks = new TreeMap<>();
    private final Map<String, OrderNode> orderIndex = new HashMap<>();
    private long tradeSeq = 0;

    SymbolOrderBook(String symbol, String baseAsset, String quoteAsset) {
        this.symbol = symbol;
        this.baseAsset = baseAsset;
        this.quoteAsset = quoteAsset;
    }

    String nextTradeId() {
        return "tr-" + symbol + "-" + (++tradeSeq);
    }

    boolean containsOrder(String orderId) {
        return orderIndex.containsKey(orderId);
    }

    OrderNode getOrder(String orderId) {
        return orderIndex.get(orderId);
    }

    TreeMap<Long, PriceLevel> sideMap(Side side) {
        return side == Side.BUY ? bids : asks;
    }

    TreeMap<Long, PriceLevel> contraMap(Side side) {
        return side == Side.BUY ? asks : bids;
    }

    boolean wouldCross(Side side, long priceTicks) {
        TreeMap<Long, PriceLevel> contra = contraMap(side);
        if (contra.isEmpty()) {
            return false;
        }
        long bestContraPrice = contra.firstKey();
        return side == Side.BUY ? priceTicks >= bestContraPrice : priceTicks <= bestContraPrice;
    }

    /**
     * Read-only FOK pre-check excluding orders blocked/canceled by STP.
     * Must be called while holding this book's lock.
     */
    boolean canFullyFill(Side side, long priceTicks, long quantity, String takerUserId, StpMode stpMode) {
        TreeMap<Long, PriceLevel> contra = contraMap(side);
        long availableQty = 0;
        for (Map.Entry<Long, PriceLevel> entry : contra.entrySet()) {
            long makerPrice = entry.getKey();
            boolean crosses = side == Side.BUY ? priceTicks >= makerPrice : priceTicks <= makerPrice;
            if (!crosses) {
                break;
            }
            OrderNode node = entry.getValue().head;
            while (node != null) {
                if (node.userId.equals(takerUserId)) {
                    if (stpMode == StpMode.CANCEL_NEWEST) {
                        return false;
                    }
                    if (stpMode == StpMode.CANCEL_OLDEST) {
                        node = node.next;
                        continue;
                    }
                }
                availableQty += node.remaining;
                if (availableQty >= quantity) {
                    return true;
                }
                node = node.next;
            }
        }
        return false;
    }

    /**
     * Read-only dry-run for MARKET BUY orders to compute exact QUOTE cost of matchable contra asks.
     * Must be called while holding this book's lock.
     */
    MarketBuyPlan planMarketBuy(long quantity, String takerUserId, StpMode stpMode) {
        long rem = quantity;
        long totalCost = 0;
        boolean willMutate = false;
        for (Map.Entry<Long, PriceLevel> entry : asks.entrySet()) {
            long makerPrice = entry.getKey();
            OrderNode node = entry.getValue().head;
            while (rem > 0 && node != null) {
                if (node.userId.equals(takerUserId)) {
                    if (stpMode == StpMode.CANCEL_NEWEST) {
                        return new MarketBuyPlan(totalCost, willMutate, false);
                    }
                    if (stpMode == StpMode.CANCEL_OLDEST) {
                        willMutate = true;
                        node = node.next;
                        continue;
                    }
                }
                long fill = Math.min(rem, node.remaining);
                try {
                    long sliceCost = Math.multiplyExact(makerPrice, fill);
                    totalCost = Math.addExact(totalCost, sliceCost);
                } catch (ArithmeticException ex) {
                    return new MarketBuyPlan(0, false, true);
                }
                rem -= fill;
                willMutate = true;
                node = node.next;
            }
            if (rem == 0) {
                break;
            }
        }
        return new MarketBuyPlan(totalCost, willMutate, false);
    }

    void addRestingOrder(OrderNode node) {
        TreeMap<Long, PriceLevel> map = sideMap(node.side);
        PriceLevel level = map.computeIfAbsent(node.priceTicks, PriceLevel::new);
        level.addLast(node);
        orderIndex.put(node.orderId, node);
    }

    void removeRestingOrder(OrderNode node) {
        orderIndex.remove(node.orderId);
        PriceLevel level = node.level;
        if (level != null) {
            level.remove(node);
            if (level.isEmpty()) {
                sideMap(node.side).remove(level.priceTicks);
            }
        }
    }

    void reduceOrderInPlace(OrderNode node, long newQuantity, long newReserved) {
        long qtyDiff = node.remaining - newQuantity;
        assert qtyDiff > 0 : "expected positive reduction";
        node.remaining = newQuantity;
        node.reservedAmount = newReserved;
        node.level.totalQuantity -= qtyDiff;
    }

    OrderBookSnapshot snapshot(int depth) {
        if (depth <= 0) {
            return new OrderBookSnapshot(symbol, List.of(), List.of());
        }
        List<BookLevel> bidLevels = new ArrayList<>(Math.min(depth, bids.size()));
        int count = 0;
        for (PriceLevel lvl : bids.values()) {
            if (count++ >= depth) {
                break;
            }
            bidLevels.add(new BookLevel(lvl.priceTicks, lvl.totalQuantity, lvl.orderCount));
        }

        List<BookLevel> askLevels = new ArrayList<>(Math.min(depth, asks.size()));
        count = 0;
        for (PriceLevel lvl : asks.values()) {
            if (count++ >= depth) {
                break;
            }
            askLevels.add(new BookLevel(lvl.priceTicks, lvl.totalQuantity, lvl.orderCount));
        }
        return new OrderBookSnapshot(symbol, List.copyOf(bidLevels), List.copyOf(askLevels));
    }

    void appendDigest(StringBuilder sb) {
        sb.append("S|").append(symbol).append('\n');
        appendSideDigest(sb, "BID", bids);
        appendSideDigest(sb, "ASK", asks);
    }

    private static void appendSideDigest(StringBuilder sb, String tag, TreeMap<Long, PriceLevel> sideMap) {
        for (PriceLevel lvl : sideMap.values()) {
            OrderNode node = lvl.head;
            while (node != null) {
                sb.append("O|").append(tag).append('|')
                  .append(node.orderId).append('|')
                  .append(node.userId).append('|')
                  .append(node.priceTicks).append('|')
                  .append(node.remaining).append('|')
                  .append(node.reservedAmount).append('\n');
                node = node.next;
            }
        }
    }
}
