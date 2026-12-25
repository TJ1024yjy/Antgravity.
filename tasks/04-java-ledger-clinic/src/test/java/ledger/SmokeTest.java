package ledger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;

public class SmokeTest {
    public static void main(String[] args) throws Exception {
        testSingleThreadedTransferAndQuery();
        testBasicBatch();
        testBasicHttp();
        System.out.println("SMOKE_OK: all 3 smoke tests passed");
    }

    private static void testSingleThreadedTransferAndQuery() {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("alice", 10_000);
        engine.createAccount("bob", 5_000);

        String txId = engine.transfer("alice", "bob", 2_500, "lunch");
        assert txId != null && !txId.isBlank() : "txId missing";
        assert engine.getBalance("alice") == 7_500 : "alice balance wrong";
        assert engine.getBalance("bob") == 7_500 : "bob balance wrong";
        assert engine.getTotalSystemBalance() == 15_000 : "total mismatch";

        PageResult page = engine.queryLedger("alice", 0, Long.MAX_VALUE, null, 10);
        assert page.items().size() == 1 : "expected 1 ledger entry";
        assert page.items().get(0).deltaCents() == -2_500 : "wrong delta";
    }

    private static void testBasicBatch() {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("a", 1_000);
        engine.createAccount("b", 1_000);
        engine.createAccount("c", 1_000);

        List<String> ids = engine.applySettlementBatch("batch-smoke-1", List.of(
                new TransferInstruction("a", "b", 200, "step1"),
                new TransferInstruction("b", "c", 100, "step2")
        ));
        assert ids.size() == 2 : "expected 2 tx ids";
        assert engine.getBalance("a") == 800;
        assert engine.getBalance("b") == 1_100;
        assert engine.getBalance("c") == 1_100;
    }

    private static void testBasicHttp() throws Exception {
        LedgerEngine engine = new LedgerEngine(64);
        engine.createAccount("u1", 4_200);
        try (LedgerHttpServer srv = new LedgerHttpServer(engine, 0, 4)) {
            int port = srv.start();
            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> r1 = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assert r1.statusCode() == 200 : "health status " + r1.statusCode();

            HttpResponse<String> r2 = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/accounts/u1")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assert r2.statusCode() == 200 && r2.body().contains("4200") : "account resp " + r2.body();
        }
    }
}
