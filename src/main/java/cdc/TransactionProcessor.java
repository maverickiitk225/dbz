package cdc;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Groups decoded {@code pgoutput} messages by transaction boundaries
 * ({@code Begin} .. {@code Commit}).
 *
 * <p>Uses the non-streaming logical replication protocol ({@code proto_version=1}),
 * where PostgreSQL's {@code ReorderBuffer} guarantees transactions do not overlap
 * on the wire and events within a transaction arrive in WAL order.
 *
 * <p>Events are buffered in order until {@link PgOutputMessage.Commit} arrives,
 * at which point a single {@link CommittedTransaction} is delivered to the consumer.
 */
public class TransactionProcessor {

    private final ChangeEventMapper mapper;
    private final Consumer<CommittedTransaction> consumer;

    private boolean inTransaction = false;
    private int activeTransactionId = -1;
    private final List<ChangeEvent> bufferedEvents = new ArrayList<>();

    public TransactionProcessor(
            ChangeEventMapper mapper,
            Consumer<CommittedTransaction> consumer
    ) {
        this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
        this.consumer = Objects.requireNonNull(consumer, "consumer must not be null");
    }

    public void process(PgOutputMessage message) {
        Objects.requireNonNull(message, "message must not be null");

        switch (message) {
            case PgOutputMessage.Begin begin -> handleBegin(begin);
            case PgOutputMessage.Commit commit -> handleCommit(commit);
            case PgOutputMessage.Insert insert -> handleDml(insert);
            case PgOutputMessage.Update update -> handleDml(update);
            case PgOutputMessage.Delete delete -> handleDml(delete);
            case PgOutputMessage.Truncate truncate -> handleDml(truncate);
            default -> {
                // Relation metadata is already cached by PgOutputDecoder; Skipped messages are ignored.
            }
        }
    }

    public boolean isInTransaction() {
        return inTransaction;
    }

    public int bufferedEventCount() {
        return bufferedEvents.size();
    }

    private void handleBegin(PgOutputMessage.Begin begin) {
        if (inTransaction) {
            throw new IllegalStateException(
                    "Received Begin for tx " + begin.transactionId()
                            + " while tx " + activeTransactionId + " is still open"
            );
        }
        inTransaction = true;
        activeTransactionId = begin.transactionId();
        bufferedEvents.clear();
    }

    private void handleDml(PgOutputMessage dml) {
        if (!inTransaction) {
            throw new IllegalStateException("Received DML message outside of an active transaction: " + dml);
        }
        bufferedEvents.addAll(mapper.mapAll(dml, activeTransactionId));
    }

    private void handleCommit(PgOutputMessage.Commit commit) {
        if (!inTransaction) {
            throw new IllegalStateException("Received Commit without a matching Begin");
        }

        CommittedTransaction committed = new CommittedTransaction(
                activeTransactionId,
                commit.commitLsn(),
                commit.endLsn(),
                List.copyOf(bufferedEvents)
        );

        // Reset state before invoking the consumer so state stays clean even if the consumer throws.
        inTransaction = false;
        activeTransactionId = -1;
        bufferedEvents.clear();

        consumer.accept(committed);
    }
}
