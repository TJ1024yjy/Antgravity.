package ledger;

public record LedgerEntry(
        String txId,
        String accountId,
        String counterpartyId,
        long deltaCents,
        long timestampMs,
        String note
) {}
