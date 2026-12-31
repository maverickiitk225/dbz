package cdc;

import java.util.List;

/**
 * A fully decoded transaction that PostgreSQL has committed.
 * Events stay in WAL order.
 */
public record CommittedTransaction(
        int transactionId,
        long commitLsn,
        long endLsn,
        List<ChangeEvent> events
) {
}
