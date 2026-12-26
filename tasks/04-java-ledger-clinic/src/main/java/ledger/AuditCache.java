package ledger;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Bounded, thread-safe LRU audit cache plus a leak-free request context.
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
                return size() > maxEntries;
            }
        };
    }

    public synchronized void put(String key, byte[] value) {
        store.put(key, value == null ? new byte[0] : value);
        // removeEldestEntry guarantees size() <= maxEntries.
    }

    public synchronized byte[] get(String key) {
        byte[] value = store.get(key);
        // Defensive copy so callers cannot mutate cached payloads; the
        // get itself refreshes LRU recency.
        return value == null ? null : value.clone();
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

    /**
     * Runs action with the given requestId bound to the current thread.
     * The previous context (if any) is restored on exit and no residual
     * value leaks to the next task pooled on this thread.
     */
    public static <T> T withRequestContext(String requestId, Supplier<T> action) {
        String previous = REQUEST_ID.get();
        REQUEST_ID.set(requestId);
        try {
            return action.get();
        } finally {
            if (previous != null) {
                REQUEST_ID.set(previous);
            } else {
                REQUEST_ID.remove();
            }
        }
    }
}
