package ledger;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Thread-safe bounded LRU audit cache with leak-free ThreadLocal request context.
 */
public class AuditCache {
    private static final ThreadLocal<String> REQUEST_ID = new ThreadLocal<>();

    private final int maxEntries;
    private final LinkedHashMap<String, byte[]> store;

    public AuditCache(int maxEntries) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be >= 1");
        }
        this.maxEntries = maxEntries;
        this.store = new LinkedHashMap<>(Math.min(maxEntries, 16), 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, byte[]> eldest) {
                return size() > AuditCache.this.maxEntries;
            }
        };
    }

    public synchronized void put(String key, byte[] value) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        byte[] copy = value == null ? null : Arrays.copyOf(value, value.length);
        store.put(key, copy);
    }

    public synchronized byte[] get(String key) {
        byte[] val = store.get(key);
        return val == null ? null : Arrays.copyOf(val, val.length);
    }

    public synchronized int size() {
        return store.size();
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
