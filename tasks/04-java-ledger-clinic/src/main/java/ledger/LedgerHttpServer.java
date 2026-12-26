package ledger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded-thread-pool HTTP server with atomic request metrics and clean shutdown.
 */
public class LedgerHttpServer implements AutoCloseable {
    private final LedgerEngine engine;
    private final int port;
    private final int maxThreads;
    private final AtomicLong totalRequests = new AtomicLong(0);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private volatile HttpServer server;
    private volatile ExecutorService executor;

    public LedgerHttpServer(LedgerEngine engine, int port, int maxThreads) {
        this.engine = Objects.requireNonNull(engine, "engine required");
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("invalid port: " + port);
        }
        if (maxThreads < 1) {
            throw new IllegalArgumentException("maxThreads must be >= 1");
        }
        this.port = port;
        this.maxThreads = maxThreads;
    }

    public synchronized int start() throws IOException {
        if (server != null) {
            return server.getAddress().getPort();
        }
        closed.set(false);
        AtomicInteger threadIdx = new AtomicInteger(0);
        ExecutorService pool = Executors.newFixedThreadPool(maxThreads, runnable -> {
            Thread t = new Thread(runnable, "ledger-http-" + threadIdx.incrementAndGet());
            t.setDaemon(true);
            return t;
        });

        HttpServer srv;
        try {
            srv = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        } catch (IOException e) {
            pool.shutdownNow();
            throw e;
        }
        srv.setExecutor(pool);

        srv.createContext("/health", exchange -> {
            totalRequests.incrementAndGet();
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                writeJson(exchange, 405, "{\"error\":\"method not allowed\"}");
                return;
            }
            writeJson(exchange, 200, "{\"status\":\"ok\"}");
        });

        srv.createContext("/metrics", exchange -> {
            long count = totalRequests.incrementAndGet();
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                writeJson(exchange, 405, "{\"error\":\"method not allowed\"}");
                return;
            }
            writeJson(exchange, 200, "{\"totalRequests\":" + count + "}");
        });

        srv.createContext("/accounts/", exchange -> {
            totalRequests.incrementAndGet();
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                writeJson(exchange, 405, "{\"error\":\"method not allowed\"}");
                return;
            }
            String path = exchange.getRequestURI().getPath();
            String accountId = path.length() > "/accounts/".length()
                    ? path.substring("/accounts/".length())
                    : "";
            if (accountId.isEmpty() || accountId.contains("/")) {
                writeJson(exchange, 404, "{\"error\":\"not found\"}");
                return;
            }
            try {
                long bal = engine.getBalance(accountId);
                writeJson(exchange, 200,
                        "{\"accountId\":\"" + escapeJson(accountId) + "\",\"balanceCents\":" + bal + "}");
            } catch (LedgerException | IllegalArgumentException e) {
                writeJson(exchange, 404, "{\"error\":\"not found\"}");
            }
        });

        this.executor = pool;
        this.server = srv;
        srv.start();
        return srv.getAddress().getPort();
    }

    public long getTotalRequests() {
        return totalRequests.get();
    }

    public int getActiveThreadsBound() {
        return maxThreads;
    }

    private static String escapeJson(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    private void writeJson(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        } finally {
            exchange.close();
        }
    }

    @Override
    public synchronized void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        HttpServer srv = this.server;
        this.server = null;
        if (srv != null) {
            srv.stop(0);
        }
        ExecutorService pool = this.executor;
        this.executor = null;
        if (pool != null) {
            pool.shutdown();
            try {
                if (!pool.awaitTermination(2, TimeUnit.SECONDS)) {
                    pool.shutdownNow();
                }
            } catch (InterruptedException e) {
                pool.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }
}
