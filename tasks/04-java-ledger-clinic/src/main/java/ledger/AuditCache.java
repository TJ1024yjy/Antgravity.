package ledger;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Thread-safe bounded LRU audit cache with leak-free ThreadLocal request context handling.
 */
public class AuditCache {
    private static final ThreadLocal<String> REQUEST_ID = new ThreadLocal<>();

    private final int maxEntries;
    private final Object lock = new Object();
    private final LinkedHashMap<String, byte[]> store;

    public AuditCache(int maxEntries) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be >= 1");
        }
        this.maxEntries = maxEntries;
        int initialCapacity = Math.min(Math.max(16, maxEntries), 1024);
        this.store = new LinkedHashMap<>(initialCapacity, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, byte[]> eldest) {
                return size() > AuditCache.this.maxEntries;
            }
        };
    }

    public void put(String key, byte[] value) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");
        byte[] copy = value.clone();
        synchronized (lock) {
            store.put(key, copy);
        }
    }

    public byte[] get(String key) {
        if (key == null) {
            return null;
        }
        byte[] value;
        synchronized (lock) {
            value = store.get(key);
        }
        return value == null ? null : value.clone();
    }

    public int size() {
        synchronized (lock) {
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
        if (action == null) {
            throw new IllegalArgumentException("action must not be null");
        }
        String previous = REQUEST_ID.get();
        if (requestId == null) {
            REQUEST_ID.remove();
        } else {
            REQUEST_ID.set(requestId);
        }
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
