package exchange;

public record OrderRequest(
        String orderId,
        String userId,
        String symbol,
        Side side,
        OrderType type,
        long priceTicks,
        long quantity,
        StpMode stpMode
) {}
