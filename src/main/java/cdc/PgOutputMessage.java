package cdc;

import java.util.List;

/**
 * Decoded pgoutput messages used by this educational engine.
 * Protocol version 1 is assumed, so DML/Relation messages do not carry an xid.
 */
public sealed interface PgOutputMessage {

    record Begin(long finalLsn, long commitTimestamp, int transactionId) implements PgOutputMessage {
    }

    record Commit(long commitLsn, long endLsn, long commitTimestamp) implements PgOutputMessage {
    }

    record Relation(RelationMetadata metadata) implements PgOutputMessage {
    }

    record Insert(int relationId, List<ColumnValue> newTuple) implements PgOutputMessage {
    }

    /**
     * @param oldTupleKind {@code 'K'} key, {@code 'O'} full old row, or {@code 0} if absent
     */
    record Update(
            int relationId,
            char oldTupleKind,
            List<ColumnValue> oldTuple,
            List<ColumnValue> newTuple
    ) implements PgOutputMessage {
    }

    /**
     * @param oldTupleKind {@code 'K'} key or {@code 'O'} full old row
     */
    record Delete(
            int relationId,
            char oldTupleKind,
            List<ColumnValue> oldTuple
    ) implements PgOutputMessage {
    }

    record Truncate(
            boolean cascade,
            boolean restartIdentity,
            List<Integer> relationIds
    ) implements PgOutputMessage {
    }

    record Skipped(char type, String reason) implements PgOutputMessage {
    }
}
