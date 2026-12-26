package ledger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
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
 * HTTP adapter with a bounded worker pool and exact request accounting.
 */
public class LedgerHttpServer implements AutoCloseable {
    private final LedgerEngine engine;
    private final int port;
    private final int maxThreads;
    private final AtomicLong totalRequests = new AtomicLong(0);

    private volatile HttpServer server;
    private volatile ExecutorService executor;

    public LedgerHttpServer(LedgerEngine engine, int port, int maxThreads) {
        this.engine = engine;
        this.port = port;
        this.maxThreads = Math.max(1, maxThreads);
    }

    public int start() throws IOException {
        HttpServer httpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        ExecutorService pool = Executors.newFixedThreadPool(
                maxThreads,
                runnable -> {
                    Thread thread = new Thread(runnable, "ledger-http-worker");
                    thread.setDaemon(true);
                    return thread;
                }
        );

        httpServer.setExecutor(pool);
        this.executor = pool;
        this.server = httpServer;

        createCountedContext("/health", this::handleHealth);
        createCountedContext("/metrics", this::handleMetrics);
        createCountedContext("/accounts/", this::handleAccount);

        httpServer.start();
        return httpServer.getAddress().getPort();
    }

    public long getTotalRequests() {
        return totalRequests.get();
    }

    public int getActiveThreadsBound() {
        return maxThreads;
    }

    private void createCountedContext(String path, HttpHandler handler) {
        server.createContext(path, exchange -> {
            totalRequests.incrementAndGet();
            try {
                handler.handle(exchange);
            } catch (Exception unexpected) {
                writeJson(exchange, 500, "{\"error\":\"internal error\"}");
            } finally {
                exchange.close();
            }
        });
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            writeJson(exchange, 405, "{\"error\":\"method not allowed\"}");
            return;
        }
        writeJson(exchange, 200, "{\"status\":\"ok\"}");
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            writeJson(exchange, 405, "{\"error\":\"method not allowed\"}");
            return;
        }
        writeJson(
                exchange,
                200,
                "{\"totalRequests\":" + totalRequests.get() + "}"
        );
    }

    private void handleAccount(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            writeJson(exchange, 405, "{\"error\":\"method not allowed\"}");
            return;
        }

        String path = exchange.getRequestURI().getPath();
        String prefix = "/accounts/";
        if (!path.startsWith(prefix) || path.length() <= prefix.length()) {
            writeJson(exchange, 404, "{\"error\":\"not found\"}");
            return;
        }

        String accountId = path.substring(prefix.length());
        try {
            long balance = engine.getBalance(accountId);
            writeJson(
                    exchange,
                    200,
                    "{\"accountId\":\"" + escapeJson(accountId)
                            + "\",\"balanceCents\":" + balance + "}"
            );
        } catch (LedgerException | IllegalArgumentException e) {
            writeJson(exchange, 404, "{\"error\":\"not found\"}");
        }
    }

    private static String escapeJson(String value) {
        StringBuilder builder = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> builder.append("\\\"");
                case '\\' -> builder.append("\\\\");
                case '\n' -> builder.append("\\n");
                case '\r' -> builder.append("\\r");
                case '\t' -> builder.append("\\t");
                default -> {
                    if (c < 0x20) {
                        builder.append(String.format("\\u%04x", (int) c));
                    } else {
                        builder.append(c);
                    }
                }
            }
        }
        return builder.toString();
    }

    private void writeJson(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream outputStream = exchange.getResponseBody()) {
            outputStream.write(bytes);
        }
    }

    @Override
    public void close() {
        HttpServer httpServer = server;
        ExecutorService pool = executor;
        server = null;
        executor = null;

        if (httpServer != null) {
            httpServer.stop(0);
        }
        if (pool != null) {
            pool.shutdownNow();
            try {
                pool.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
