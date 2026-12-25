package ledger;

public record TransferInstruction(
        String fromAccountId,
        String toAccountId,
        long amountCents,
        String note
) {}
