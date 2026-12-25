package ledger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded-thread-pool HTTP server with exact atomic request metrics and clean shutdown.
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
        if (maxThreads < 1) {
            throw new IllegalArgumentException("maxThreads must be >= 1");
        }
        this.engine = engine;
        this.port = port;
        this.maxThreads = maxThreads;
    }

    public int start() throws IOException {
        if (closed.get()) {
            throw new IllegalStateException("server is closed");
        }
        synchronized (this) {
            if (server != null) {
                return server.getAddress().getPort();
            }
            HttpServer srv = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
            AtomicLong threadNum = new AtomicLong(0);
            ThreadFactory tf = r -> {
                Thread t = new Thread(r, "ledger-http-" + threadNum.incrementAndGet());
                t.setDaemon(true);
                return t;
            };
            ExecutorService pool = Executors.newFixedThreadPool(maxThreads, tf);
            srv.setExecutor(pool);

            srv.createContext("/", this::handleExchange);
            this.executor = pool;
            this.server = srv;
            srv.start();
            return srv.getAddress().getPort();
        }
    }

    private void handleExchange(HttpExchange exchange) throws IOException {
        totalRequests.incrementAndGet();
        try {
            String path = exchange.getRequestURI().getPath();
            if (path == null) {
                writeJson(exchange, 404, "{\"error\":\"not found\"}");
                return;
            }
            if (path.equals("/health")) {
                writeJson(exchange, 200, "{\"status\":\"ok\"}");
                return;
            }
            if (path.equals("/metrics")) {
                writeJson(exchange, 200, "{\"totalRequests\":" + totalRequests.get() + "}");
                return;
            }
            if (path.startsWith("/accounts/") && path.length() > "/accounts/".length()) {
                String accountId = URLDecoder.decode(path.substring("/accounts/".length()), StandardCharsets.UTF_8);
                try {
                    long bal = engine.getBalance(accountId);
                    writeJson(exchange, 200,
                            "{\"accountId\":\"" + jsonEscape(accountId) + "\",\"balanceCents\":" + bal + "}");
                } catch (LedgerException e) {
                    writeJson(exchange, 404, "{\"error\":\"not found\"}");
                }
                return;
            }
            writeJson(exchange, 404, "{\"error\":\"not found\"}");
        } catch (Exception e) {
            try {
                writeJson(exchange, 500, "{\"error\":\"internal error\"}");
            } catch (Exception ignored) {
                // connection may already be closed
            }
        } finally {
            exchange.close();
        }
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

    private static String jsonEscape(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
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

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        HttpServer srv = this.server;
        ExecutorService pool = this.executor;
        if (srv != null) {
            srv.stop(0);
        }
        if (pool != null) {
            pool.shutdown();
            try {
                if (!pool.awaitTermination(3, TimeUnit.SECONDS)) {
                    pool.shutdownNow();
                    pool.awaitTermination(1, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                pool.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }
}
