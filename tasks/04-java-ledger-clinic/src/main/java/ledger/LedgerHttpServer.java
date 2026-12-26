package ledger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * HTTP server with bounded thread pool, atomic request counter, JSON escaping, and clean shutdown.
 */
public class LedgerHttpServer implements AutoCloseable {
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private final LedgerEngine engine;
    private final int port;
    private final int maxThreads;
    private final AtomicLong totalRequests = new AtomicLong(0);
    private HttpServer server;
    private ExecutorService executor;

    public LedgerHttpServer(LedgerEngine engine, int port, int maxThreads) {
        if (engine == null) {
            throw new IllegalArgumentException("engine must not be null");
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

    public synchronized int start() throws IOException {
        if (server != null) {
            throw new IllegalStateException("Server already started");
        }
        int backlog = Math.max(128, Math.min(maxThreads, 256) * 4);
        HttpServer created = HttpServer.create(new InetSocketAddress("127.0.0.1", port), backlog);
        AtomicInteger workerSeq = new AtomicInteger(0);
        ThreadPoolExecutor pool = new ThreadPoolExecutor(
                maxThreads,
                maxThreads,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread t = new Thread(runnable, "ledger-http-" + workerSeq.incrementAndGet());
                    t.setDaemon(true);
                    return t;
                }
        );

        created.setExecutor(pool);
        created.createContext("/health", exchange -> handle(exchange, (count) ->
                writeJson(exchange, 200, "{\"status\":\"ok\"}")));

        created.createContext("/metrics", exchange -> handle(exchange, (count) ->
                writeJson(exchange, 200, "{\"totalRequests\":" + count + "}")));

        created.createContext("/accounts/", exchange -> handle(exchange, (count) -> {
            String path = exchange.getRequestURI().getPath();
            String accountId = path.substring("/accounts/".length());
            try {
                long bal = engine.getBalance(accountId);
                writeJson(exchange, 200,
                        "{\"accountId\":\"" + escapeJson(accountId) + "\",\"balanceCents\":" + bal + "}");
            } catch (LedgerException e) {
                writeJson(exchange, 404, "{\"error\":\"not found\"}");
            }
        }));

        try {
            created.start();
        } catch (RuntimeException e) {
            pool.shutdownNow();
            throw e;
        }
        this.server = created;
        this.executor = pool;
        return created.getAddress().getPort();
    }

    public long getTotalRequests() {
        return totalRequests.get();
    }

    public int getActiveThreadsBound() {
        return maxThreads;
    }

    @FunctionalInterface
    private interface RequestAction {
        void run(long requestCount) throws IOException;
    }

    private void handle(HttpExchange exchange, RequestAction action) throws IOException {
        boolean headersSent = false;
        try {
            long count = totalRequests.incrementAndGet();
            drainRequestBody(exchange);
            if (!"GET".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                writeJson(exchange, 405, "{\"error\":\"method not allowed\"}");
                headersSent = true;
                return;
            }
            action.run(count);
            headersSent = true;
        } catch (Exception e) {
            if (!headersSent && exchange.getResponseCode() == -1) {
                try {
                    writeJson(exchange, 500, "{\"error\":\"internal server error\"}");
                } catch (IOException ignored) {
                    // Connection already closed by peer.
                }
            }
        } finally {
            exchange.close();
        }
    }

    private static void drainRequestBody(HttpExchange exchange) throws IOException {
        try (InputStream is = exchange.getRequestBody()) {
            byte[] buf = new byte[256];
            while (is.read(buf) != -1) {
                // discard
            }
        }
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
        StringBuilder sb = new StringBuilder(s.length() + 8);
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
                        sb.append("\\u00").append(HEX[(c >>> 4) & 0xF]).append(HEX[c & 0xF]);
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }

    @Override
    public synchronized void close() {
        if (server != null) {
            server.stop(0);
            server = null;
        }
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                    executor.awaitTermination(2, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
            executor = null;
        }
    }
}
