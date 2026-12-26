package ledger;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Bounded, thread-safe LRU audit cache with leak-free request context.
 */
public class AuditCache {
    private static final ThreadLocal<String> REQUEST_ID = new ThreadLocal<>();

    private final int maxEntries;
    private final Map<String, byte[]> store;

    public AuditCache(int maxEntries) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be >= 1");
        }
        this.maxEntries = maxEntries;
        this.store = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, byte[]> eldest) {
                return size() > AuditCache.this.maxEntries;
            }
        };
    }

    public void put(String key, byte[] value) {
        if (key == null) {
            throw new IllegalArgumentException("key required");
        }
        byte[] copy = value == null ? null : value.clone();
        synchronized (store) {
            store.put(key, copy);
        }
    }

    public byte[] get(String key) {
        synchronized (store) {
            byte[] v = store.get(key); // access-order: hit refreshes recency
            return v == null ? null : v.clone();
        }
    }

    public int size() {
        synchronized (store) {
            return store.size();
        }
    }

    public int getMaxEntries() {
        return maxEntries;
    }

    public static String currentRequestId() {
        return REQUEST_ID.get();
    }

    public static <T> T withRequestContext(String requestId, Supplier<T> action) {
        String previous = REQUEST_ID.get();
        REQUEST_ID.set(requestId);
        try {
            return action.get();
        } finally {
            if (previous == null) {
                REQUEST_ID.remove();
            } else {
                REQUEST_ID.set(previous);
            }
        }
    }
}