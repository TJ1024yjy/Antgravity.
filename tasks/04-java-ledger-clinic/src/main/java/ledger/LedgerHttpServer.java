package ledger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Embedded HTTP server with bounded worker pool, atomic request metrics,
 * ThreadLocal context hygiene, and clean resource shutdown.
 */
public class LedgerHttpServer implements AutoCloseable {
    private final LedgerEngine engine;
    private final int port;
    private final int maxThreads;
    private final AtomicLong totalRequests = new AtomicLong(0);
    private final Object lifecycleLock = new Object();

    private HttpServer server;
    private ExecutorService executor;

    public LedgerHttpServer(LedgerEngine engine, int port, int maxThreads) {
        if (engine == null) {
            throw new IllegalArgumentException("engine required");
        }
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        if (maxThreads < 1) {
            throw new IllegalArgumentException("maxThreads must be >= 1");
        }
        this.engine = engine;
        this.port = port;
        this.maxThreads = maxThreads;
    }

    public int start() throws IOException {
        synchronized (lifecycleLock) {
            if (server != null) {
                throw new IllegalStateException("LedgerHttpServer is already started");
            }
            int backlog = Math.max(128, maxThreads * 16);
            HttpServer createdServer = HttpServer.create(new InetSocketAddress("127.0.0.1", port), backlog);
            ExecutorService createdExecutor = createBoundedExecutor(maxThreads);

            try {
                createdServer.setExecutor(createdExecutor);

                createdServer.createContext("/health", exchange -> handleRequest(exchange, () -> {
                    totalRequests.incrementAndGet();
                    writeJson(exchange, 200, "{\"status\":\"ok\"}");
                }));

                createdServer.createContext("/metrics", exchange -> handleRequest(exchange, () -> {
                    long count = totalRequests.incrementAndGet();
                    writeJson(exchange, 200, "{\"totalRequests\":" + count + "}");
                }));

                createdServer.createContext("/accounts/", exchange -> handleRequest(exchange, () -> {
                    totalRequests.incrementAndGet();
                    String path = exchange.getRequestURI().getPath();
                    String accountId = path != null && path.length() > "/accounts/".length()
                            ? path.substring("/accounts/".length())
                            : "";
                    if (accountId.isEmpty()) {
                        writeJson(exchange, 404, "{\"error\":\"not found\"}");
                        return;
                    }
                    try {
                        long bal = engine.getBalance(accountId);
                        writeJson(exchange, 200,
                                "{\"accountId\":\"" + escapeJson(accountId) + "\",\"balanceCents\":" + bal + "}");
                    } catch (LedgerException e) {
                        writeJson(exchange, 404, "{\"error\":\"not found\"}");
                    }
                }));

                createdServer.start();
                this.server = createdServer;
                this.executor = createdExecutor;
                return createdServer.getAddress().getPort();
            } catch (RuntimeException e) {
                createdServer.stop(0);
                shutdownExecutor(createdExecutor);
                throw e;
            }
        }
    }

    public long getTotalRequests() {
        return totalRequests.get();
    }

    public int getActiveThreadsBound() {
        return maxThreads;
    }

    @FunctionalInterface
    private interface ExchangeAction {
        void execute() throws IOException;
    }

    private void handleRequest(HttpExchange exchange, ExchangeAction action) throws IOException {
        String requestId = exchange.getRequestHeaders().getFirst("X-Request-Id");
        try {
            IOException thrown = AuditCache.withRequestContext(requestId, () -> {
                try {
                    action.execute();
                    return null;
                } catch (IOException e) {
                    return e;
                }
            });
            if (thrown != null) {
                throw thrown;
            }
        } finally {
            exchange.close();
        }
    }

    private ExecutorService createBoundedExecutor(int poolSize) {
        ThreadFactory factory = new ThreadFactory() {
            private final AtomicInteger threadNum = new AtomicInteger(1);

            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r, "ledger-http-worker-" + threadNum.getAndIncrement());
                t.setDaemon(true);
                return t;
            }
        };
        return new ThreadPoolExecutor(
                poolSize,
                poolSize,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                factory
        );
    }

    private void writeJson(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String escapeJson(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }

    private static void shutdownExecutor(ExecutorService exec) {
        exec.shutdown();
        try {
            if (!exec.awaitTermination(5, TimeUnit.SECONDS)) {
                exec.shutdownNow();
                exec.awaitTermination(2, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            exec.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        HttpServer srv;
        ExecutorService exec;
        synchronized (lifecycleLock) {
            srv = this.server;
            exec = this.executor;
            this.server = null;
            this.executor = null;
        }
        if (srv != null) {
            srv.stop(0);
        }
        if (exec != null) {
            shutdownExecutor(exec);
        }
    }
}
