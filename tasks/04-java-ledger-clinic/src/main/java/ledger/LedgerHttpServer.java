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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded-thread-pool HTTP server with exact atomic request metrics.
 */
public class LedgerHttpServer implements AutoCloseable {
    private final LedgerEngine engine;
    private final int port;
    private final int maxThreads;
    private final AtomicLong totalRequests = new AtomicLong(0);
    private final AtomicInteger threadSeq = new AtomicInteger(0);
    private volatile HttpServer server;
    private volatile ExecutorService executor;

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
        synchronized (this) {
            if (server != null) {
                return server.getAddress().getPort();
            }
            HttpServer created = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
            ExecutorService pool = Executors.newFixedThreadPool(maxThreads, command -> {
                Thread t = new Thread(command, "ledger-http-" + threadSeq.incrementAndGet());
                t.setDaemon(true);
                return t;
            });
            created.setExecutor(pool);

            created.createContext("/health", exchange -> {
                try {
                    totalRequests.incrementAndGet();
                    writeJson(exchange, 200, "{\"status\":\"ok\"}");
                } finally {
                    exchange.close();
                }
            });

            created.createContext("/metrics", exchange -> {
                try {
                    long count = totalRequests.incrementAndGet();
                    writeJson(exchange, 200, "{\"totalRequests\":" + count + "}");
                } finally {
                    exchange.close();
                }
            });

            created.createContext("/accounts/", exchange -> {
                try {
                    totalRequests.incrementAndGet();
                    String path = exchange.getRequestURI().getPath();
                    String accountId = path.substring("/accounts/".length());
                    try {
                        long bal = engine.getBalance(accountId);
                        writeJson(exchange, 200,
                                "{\"accountId\":\"" + jsonEscape(accountId)
                                        + "\",\"balanceCents\":" + bal + "}");
                    } catch (LedgerException e) {
                        writeJson(exchange, 404, "{\"error\":\"not found\"}");
                    }
                } finally {
                    exchange.close();
                }
            });

            created.start();
            server = created;
            executor = pool;
            return created.getAddress().getPort();
        }
    }

    public long getTotalRequests() {
        return totalRequests.get();
    }

    public int getActiveThreadsBound() {
        return maxThreads;
    }

    private static String jsonEscape(String value) {
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '"' -> sb.append("\\\"");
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
        }
    }

    @Override
    public void close() {
        HttpServer s = server;
        if (s != null) {
            server = null;
            s.stop(0);
        }
        ExecutorService pool = executor;
        if (pool != null) {
            executor = null;
            pool.shutdownNow();
            try {
                pool.awaitTermination(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
