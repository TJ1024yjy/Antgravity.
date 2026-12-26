package exchange;

public record Trade(
        String tradeId,
        String symbol,
        String buyOrderId,
        String sellOrderId,
        String buyerId,
        String sellerId,
        long priceTicks,
        long quantity
) {}
