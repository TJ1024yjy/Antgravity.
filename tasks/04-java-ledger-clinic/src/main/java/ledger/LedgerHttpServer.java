package ledger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * Legacy HTTP server with unbounded per-request threads and non-atomic counters.
 */
public class LedgerHttpServer implements AutoCloseable {
    private final LedgerEngine engine;
    private final int port;
    private final int maxThreads;
    private HttpServer server;
    private long totalRequests = 0; // Bug: non-atomic!

    public LedgerHttpServer(LedgerEngine engine, int port, int maxThreads) {
        this.engine = engine;
        this.port = port;
        this.maxThreads = maxThreads;
    }

    public int start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        // Bug: spawns a brand new thread for every single request (unbounded)!
        server.setExecutor(command -> new Thread(command).start());

        server.createContext("/health", exchange -> {
            totalRequests++;
            writeJson(exchange, 200, "{\"status\":\"ok\"}");
        });

        server.createContext("/metrics", exchange -> {
            totalRequests++;
            writeJson(exchange, 200, "{\"totalRequests\":" + totalRequests + "}");
        });

        server.createContext("/accounts/", exchange -> {
            totalRequests++;
            String path = exchange.getRequestURI().getPath();
            String accountId = path.substring("/accounts/".length());
            try {
                long bal = engine.getBalance(accountId);
                writeJson(exchange, 200,
                        "{\"accountId\":\"" + accountId + "\",\"balanceCents\":" + bal + "}");
            } catch (LedgerException e) {
                writeJson(exchange, 404, "{\"error\":\"not found\"}");
            }
        });

        server.start();
        return server.getAddress().getPort();
    }

    public long getTotalRequests() {
        return totalRequests;
    }

    public int getActiveThreadsBound() {
        return Integer.MAX_VALUE;
    }

    private void writeJson(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    @Override
    public void close() {
        if (server != null) {
            server.stop(0);
        }
    }
}
