package ledger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * HTTP front-end with a bounded worker pool, precise atomic request
 * counting and deterministic resource cleanup.
 */
public class LedgerHttpServer implements AutoCloseable {
    private final LedgerEngine engine;
    private final int port;
    private final int maxThreads;
    private HttpServer server;
    private ExecutorService executor;
    private final AtomicLong totalRequests = new AtomicLong(0);

    public LedgerHttpServer(LedgerEngine engine, int port, int maxThreads) {
        this.engine = engine;
        this.port = port;
        this.maxThreads = Math.max(1, maxThreads);
    }

    public int start() throws IOException {
        if (server != null) {
            return server.getAddress().getPort();
        }
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        executor = Executors.newFixedThreadPool(maxThreads);
        server.setExecutor(executor);

        server.createContext("/health", exchange -> {
            totalRequests.incrementAndGet();
            writeJson(exchange, 200, "{\"status\":\"ok\"}");
        });

        server.createContext("/metrics", exchange -> {
            totalRequests.incrementAndGet();
            writeJson(exchange, 200,
                    "{\"totalRequests\":" + totalRequests.get() + "}");
        });

        server.createContext("/accounts/", exchange -> {
            totalRequests.incrementAndGet();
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
        return totalRequests.get();
    }

    public int getActiveThreadsBound() {
        return maxThreads;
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
            server = null;
        }
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(2, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
            executor = null;
        }
    }
}
