package ledger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * HTTP facade with a bounded worker pool, exact atomic request counting and
 * leak-free shutdown.
 */
public class LedgerHttpServer implements AutoCloseable {
    private final LedgerEngine engine;
    private final int port;
    private final int maxThreads;
    private HttpServer server;
    private ThreadPoolExecutor executor;
    private final AtomicLong totalRequests = new AtomicLong(0);

    public LedgerHttpServer(LedgerEngine engine, int port, int maxThreads) {
        if (engine == null) {
            throw new IllegalArgumentException("engine required");
        }
        if (maxThreads < 1) {
            throw new IllegalArgumentException("maxThreads must be >= 1");
        }
        this.engine = engine;
        this.port = port;
        this.maxThreads = maxThreads;
    }

    public int start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        executor = new ThreadPoolExecutor(
                maxThreads, maxThreads,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(),
                r -> {
                    Thread t = new Thread(r, "ledger-http-worker");
                    t.setDaemon(true);
                    return t;
                });
        executor.allowCoreThreadTimeOut(true);
        server.setExecutor(executor);

        server.createContext("/health", exchange -> {
            totalRequests.incrementAndGet();
            writeJson(exchange, 200, "{\"status\":\"ok\"}");
        });

        server.createContext("/metrics", exchange -> {
            long count = totalRequests.incrementAndGet();
            writeJson(exchange, 200, "{\"totalRequests\":" + count + "}");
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