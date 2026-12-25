package ledger;

import java.util.List;

public record PageResult(
        List<LedgerEntry> items,
        String nextCursor
) {}
