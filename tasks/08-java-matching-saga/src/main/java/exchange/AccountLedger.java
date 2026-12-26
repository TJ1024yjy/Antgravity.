package exchange;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Fine-grained per-user account ledger with canonical lexicographical locking.
 * Lock level: Level 2 (acquired after SymbolOrderBook lock, before EngineWal lock).
 */
final class AccountLedger {

    static final class UserAccount {
        final String userId;
        final ReentrantLock lock = new ReentrantLock();
        private final Map<String, long[]> assets = new HashMap<>(); // asset -> [available, reserved]

        UserAccount(String userId) {
            this.userId = userId;
        }

        long[] getOrCreateAsset(String asset) {
            return assets.computeIfAbsent(asset, k -> new long[2]);
        }

        long[] getAssetOrNull(String asset) {
            return assets.get(asset);
        }

        boolean tryReserve(String asset, long amount) {
            if (amount < 0) {
                return false;
            }
            if (amount == 0) {
                return true;
            }
            long[] bal = assets.get(asset);
            if (bal == null || bal[0] < amount) {
                return false;
            }
            bal[0] -= amount;
            bal[1] += amount;
            return true;
        }

        void unreserve(String asset, long amount) {
            if (amount == 0) {
                return;
            }
            long[] bal = assets.get(asset);
            assert bal != null && bal[1] >= amount : "reserved underflow for " + userId + " " + asset;
            bal[1] -= amount;
            bal[0] += amount;
        }

        void deposit(String asset, long amount) {
            long[] bal = getOrCreateAsset(asset);
            bal[0] = Math.addExact(bal[0], amount);
        }

        void appendDigest(StringBuilder sb) {
            if (assets.isEmpty()) {
                return;
            }
            String[] keys = assets.keySet().toArray(new String[0]);
            Arrays.sort(keys);
            for (String asset : keys) {
                long[] bal = assets.get(asset);
                if (bal[0] != 0 || bal[1] != 0) {
                    sb.append("B|")
                      .append(userId).append('|')
                      .append(asset).append('|')
                      .append(bal[0]).append('|')
                      .append(bal[1]).append('\n');
                }
            }
        }
    }

    private final ConcurrentHashMap<String, UserAccount> accounts = new ConcurrentHashMap<>();

    UserAccount getOrCreateAccount(String userId) {
        UserAccount acc = accounts.get(userId);
        if (acc != null) {
            return acc;
        }
        return accounts.computeIfAbsent(userId, UserAccount::new);
    }

    BalanceSnapshot getBalance(String userId, String asset) {
        if (userId == null || asset == null) {
            return new BalanceSnapshot(0, 0);
        }
        UserAccount acc = accounts.get(userId);
        if (acc == null) {
            return new BalanceSnapshot(0, 0);
        }
        acc.lock.lock();
        try {
            long[] bal = acc.getAssetOrNull(asset);
            return bal == null ? new BalanceSnapshot(0, 0) : new BalanceSnapshot(bal[0], bal[1]);
        } finally {
            acc.lock.unlock();
        }
    }

    void unreserve(String userId, String asset, long amount) {
        if (amount == 0) {
            return;
        }
        UserAccount acc = getOrCreateAccount(userId);
        acc.lock.lock();
        try {
            acc.unreserve(asset, amount);
        } finally {
            acc.lock.unlock();
        }
    }

    /**
     * Atomically settles a trade between buyer and seller using canonical userId lock ordering.
     * Buyer receives baseAsset and any price improvement refund on quoteAsset.
     * Seller delivers reserved baseAsset and receives tradeCost in quoteAsset.
     */
    void settleTrade(
            String buyerId,
            String sellerId,
            String baseAsset,
            String quoteAsset,
            long execPrice,
            long buyerReservedPrice,
            long fillQty
    ) {
        long tradeCost = Math.multiplyExact(execPrice, fillQty);
        long buyerReservedCost = Math.multiplyExact(buyerReservedPrice, fillQty);
        long priceImprovement = buyerReservedCost - tradeCost;
        assert priceImprovement >= 0 : "negative price improvement: " + priceImprovement;

        if (buyerId.equals(sellerId)) {
            UserAccount acc = getOrCreateAccount(buyerId);
            acc.lock.lock();
            try {
                long[] quoteBal = acc.getOrCreateAsset(quoteAsset);
                long[] baseBal = acc.getOrCreateAsset(baseAsset);
                assert quoteBal[1] >= buyerReservedCost : "self buyer quote reserved underflow";
                assert baseBal[1] >= fillQty : "self seller base reserved underflow";
                quoteBal[1] -= buyerReservedCost;
                quoteBal[0] += buyerReservedCost;
                baseBal[1] -= fillQty;
                baseBal[0] += fillQty;
            } finally {
                acc.lock.unlock();
            }
            return;
        }

        UserAccount buyerAcc = getOrCreateAccount(buyerId);
        UserAccount sellerAcc = getOrCreateAccount(sellerId);
        UserAccount first;
        UserAccount second;
        if (buyerId.compareTo(sellerId) < 0) {
            first = buyerAcc;
            second = sellerAcc;
        } else {
            first = sellerAcc;
            second = buyerAcc;
        }

        first.lock.lock();
        try {
            second.lock.lock();
            try {
                long[] buyerQuote = buyerAcc.getOrCreateAsset(quoteAsset);
                long[] buyerBase = buyerAcc.getOrCreateAsset(baseAsset);
                long[] sellerQuote = sellerAcc.getOrCreateAsset(quoteAsset);
                long[] sellerBase = sellerAcc.getOrCreateAsset(baseAsset);

                assert buyerQuote[1] >= buyerReservedCost : "buyer quote reserved underflow";
                assert sellerBase[1] >= fillQty : "seller base reserved underflow";

                buyerQuote[1] -= buyerReservedCost;
                buyerQuote[0] += priceImprovement;
                buyerBase[0] += fillQty;

                sellerBase[1] -= fillQty;
                sellerQuote[0] += tradeCost;
            } finally {
                second.lock.unlock();
            }
        } finally {
            first.lock.unlock();
        }
    }

    /**
     * Acquires all current user account locks in canonical lexicographical order,
     * appends deterministic balance state to sb, and releases locks in reverse order.
     */
    void appendAllDigestsLocked(StringBuilder sb) {
        String[] userIds = accounts.keySet().toArray(new String[0]);
        Arrays.sort(userIds);
        List<UserAccount> locked = new ArrayList<>(userIds.length);
        try {
            for (String uid : userIds) {
                UserAccount acc = accounts.get(uid);
                if (acc != null) {
                    acc.lock.lock();
                    locked.add(acc);
                }
            }
            for (UserAccount acc : locked) {
                acc.appendDigest(sb);
            }
        } finally {
            for (int i = locked.size() - 1; i >= 0; i--) {
                locked.get(i).lock.unlock();
            }
        }
    }
}
