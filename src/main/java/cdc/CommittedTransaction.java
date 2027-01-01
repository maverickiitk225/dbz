package cdc;

import java.util.List;

public record CommittedTransaction(
        int transactionId,
        long commitLsn,
        long endLsn,
        List<ChangeEvent> events
) {
}
