package exchange;

import java.util.List;

public class SmokeTest {
    public static void main(String[] args) {
        try (MatchingEngine engine = new MatchingEngine()) {
            engine.registerSymbol("BTC-USD");
            engine.deposit("alice", "USD", 100_000);
            engine.deposit("bob", "BTC", 10);

            OrderResult sell = engine.submitOrder(new OrderRequest(
                    "s1", "bob", "BTC-USD", Side.SELL, OrderType.LIMIT, 100, 5, StpMode.NONE));
            assert sell.status() == OrderStatus.OPEN : "expected OPEN sell";

            OrderResult buy = engine.submitOrder(new OrderRequest(
                    "b1", "alice", "BTC-USD", Side.BUY, OrderType.LIMIT, 100, 3, StpMode.NONE));
            assert buy.status() == OrderStatus.FILLED : "expected FILLED buy";
            assert buy.filledQty() == 3 : "expected filledQty=3";
            assert buy.trades().size() == 1 : "expected 1 trade";
        }

        SagaOrchestrator saga = new SagaOrchestrator(null, 1);
        SagaStatus st = saga.executeSaga("saga-smoke-1", List.of(
                new SagaStep() {
                    @Override public String name() { return "step1"; }
                    @Override public void execute(String id) {}
                    @Override public void compensate(String id) {}
                }
        ));
        assert st == SagaStatus.COMPLETED : "expected COMPLETED";
        System.out.println("SMOKE_OK: Task 08 smoke tests passed");
    }
}
