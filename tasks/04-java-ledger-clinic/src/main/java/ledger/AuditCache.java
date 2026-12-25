package ledger;

import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Legacy audit cache with unbounded memory growth and ThreadLocal leak.
 */
public class AuditCache {
    private static final ThreadLocal<String> REQUEST_ID = new ThreadLocal<>();

    private final int maxEntries;
    private final ConcurrentHashMap<String, byte[]> store = new ConcurrentHashMap<>();

    public AuditCache(int maxEntries) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be >= 1");
        }
        this.maxEntries = maxEntries;
    }

    public void put(String key, byte[] value) {
        store.put(key, value);
    }

    public byte[] get(String key) {
        return store.get(key);
    }

    public int size() {
        return store.size();
    }

    public int getMaxEntries() {
        return maxEntries;
    }

    public static String currentRequestId() {
        return REQUEST_ID.get();
    }

    public static <T> T withRequestContext(String requestId, Supplier<T> action) {
        REQUEST_ID.set(requestId);
        // Bug: never cleans up ThreadLocal!
        return action.get();
    }
}
