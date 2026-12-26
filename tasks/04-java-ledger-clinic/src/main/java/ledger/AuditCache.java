package ledger;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Thread-safe bounded LRU audit cache with leak-free ThreadLocal request context propagation.
 */
public class AuditCache {
    private static final ThreadLocal<String> REQUEST_ID = new ThreadLocal<>();

    private final int maxEntries;
    private final ReentrantLock lock = new ReentrantLock();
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
        lock.lock();
        try {
            store.put(key, copy);
        } finally {
            lock.unlock();
        }
    }

    public byte[] get(String key) {
        if (key == null) {
            return null;
        }
        lock.lock();
        try {
            byte[] value = store.get(key);
            return value == null ? null : value.clone();
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return store.size();
        } finally {
            lock.unlock();
        }
    }

    public int getMaxEntries() {
        return maxEntries;
    }

    public static String currentRequestId() {
        return REQUEST_ID.get();
    }

    public static <T> T withRequestContext(String requestId, Supplier<T> action) {
        Objects.requireNonNull(action, "action must not be null");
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
