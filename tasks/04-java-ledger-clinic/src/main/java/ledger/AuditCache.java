package ledger;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Bounded, concurrency-safe LRU audit cache with hygienic request context handling.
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
        this.store = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, byte[]> eldest) {
                return size() > AuditCache.this.maxEntries;
            }
        };
    }

    public void put(String key, byte[] value) {
        if (key == null || value == null) {
            return;
        }
        byte[] copy = value.clone();
        synchronized (store) {
            store.put(key, copy);
            if (store.size() > maxEntries) {
                Iterator<Map.Entry<String, byte[]>> it = store.entrySet().iterator();
                while (store.size() > maxEntries && it.hasNext()) {
                    it.next();
                    it.remove();
                }
            }
        }
    }

    public byte[] get(String key) {
        if (key == null) {
            return null;
        }
        synchronized (store) {
            byte[] val = store.get(key);
            return val == null ? null : val.clone();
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
