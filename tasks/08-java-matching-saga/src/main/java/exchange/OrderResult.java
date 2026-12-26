package exchange;

import java.util.List;

public record OrderResult(
        String orderId,
        OrderStatus status,
        long filledQty,
        long remainingQty,
        List<Trade> trades
) {}
