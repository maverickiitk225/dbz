package cdc;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TransactionProcessorTest {

    private static final int REL_ID = 16385;

    private static RelationMetadata usersRelation() {
        return new RelationMetadata(
                REL_ID,
                "public",
                "users",
                'f',
                List.of(
                        new RelationMetadata.ColumnMetadata("id", 23, -1, true),
                        new RelationMetadata.ColumnMetadata("name", 25, -1, false),
                        new RelationMetadata.ColumnMetadata("email", 25, -1, false)
                )
        );
    }

    private static ChangeEventMapper mapper() {
        RelationMetadata meta = usersRelation();
        return new ChangeEventMapper(id -> id == REL_ID ? meta : null);
    }

    @Test
    void buffersMultipleEventsUntilCommitAndPreservesOrder() {
        List<CommittedTransaction> delivered = new ArrayList<>();
        TransactionProcessor processor = new TransactionProcessor(mapper(), delivered::add);

        long commitLsn = Lsn.parse("0/194A500");
        long endLsn = Lsn.parse("0/194A538");

        processor.process(new PgOutputMessage.Begin(commitLsn, 1000L, 1024));
        processor.process(new PgOutputMessage.Relation(usersRelation()));
        processor.process(new PgOutputMessage.Insert(
                REL_ID,
                List.of(ColumnValue.text("1"), ColumnValue.text("Alice"), ColumnValue.text("alice@example.com"))
        ));
        processor.process(new PgOutputMessage.Update(
                REL_ID,
                'O',
                List.of(ColumnValue.text("1"), ColumnValue.text("Alice"), ColumnValue.text("alice@example.com")),
                List.of(ColumnValue.text("1"), ColumnValue.text("Alicia"), ColumnValue.text("alicia@example.com"))
        ));
        processor.process(new PgOutputMessage.Delete(
                REL_ID,
                'O',
                List.of(ColumnValue.text("1"), ColumnValue.text("Alicia"), ColumnValue.text("alicia@example.com"))
        ));

        // Nothing should be delivered before Commit arrives.
        assertTrue(delivered.isEmpty());
        assertTrue(processor.isInTransaction());
        assertEquals(3, processor.bufferedEventCount());

        processor.process(new PgOutputMessage.Commit(commitLsn, endLsn, 1000L));

        assertFalse(processor.isInTransaction());
        assertEquals(0, processor.bufferedEventCount());
        assertEquals(1, delivered.size());

        CommittedTransaction tx = delivered.get(0);
        assertEquals(1024, tx.transactionId());
        assertEquals(commitLsn, tx.commitLsn());
        assertEquals(endLsn, tx.endLsn());
        assertEquals(3, tx.events().size());
        assertEquals(ChangeEvent.Operation.INSERT, tx.events().get(0).operation());
        assertEquals(ChangeEvent.Operation.UPDATE, tx.events().get(1).operation());
        assertEquals(ChangeEvent.Operation.DELETE, tx.events().get(2).operation());
        assertTrue(tx.events().stream().allMatch(e -> e.transactionId() == 1024));
    }

    @Test
    void handlesMultipleSequentialTransactionsIndependently() {
        List<CommittedTransaction> delivered = new ArrayList<>();
        TransactionProcessor processor = new TransactionProcessor(mapper(), delivered::add);

        processor.process(new PgOutputMessage.Begin(100L, 10L, 1));
        processor.process(new PgOutputMessage.Insert(
                REL_ID,
                List.of(ColumnValue.text("1"), ColumnValue.text("Alice"), ColumnValue.text("a@x.com"))
        ));
        processor.process(new PgOutputMessage.Commit(100L, 120L, 10L));

        processor.process(new PgOutputMessage.Begin(200L, 20L, 2));
        processor.process(new PgOutputMessage.Insert(
                REL_ID,
                List.of(ColumnValue.text("2"), ColumnValue.text("Bob"), ColumnValue.text("b@x.com"))
        ));
        processor.process(new PgOutputMessage.Commit(200L, 220L, 20L));

        assertEquals(2, delivered.size());
        assertEquals(1, delivered.get(0).transactionId());
        assertEquals(1, delivered.get(0).events().size());
        assertEquals("Alice", delivered.get(0).events().get(0).after().get("name"));

        assertEquals(2, delivered.get(1).transactionId());
        assertEquals(1, delivered.get(1).events().size());
        assertEquals("Bob", delivered.get(1).events().get(0).after().get("name"));
    }

    @Test
    void deliversEmptyCommittedTransactionForEmptyBeginCommit() {
        List<CommittedTransaction> delivered = new ArrayList<>();
        TransactionProcessor processor = new TransactionProcessor(mapper(), delivered::add);

        processor.process(new PgOutputMessage.Begin(100L, 10L, 5));
        processor.process(new PgOutputMessage.Commit(100L, 120L, 10L));

        assertEquals(1, delivered.size());
        assertEquals(5, delivered.get(0).transactionId());
        assertTrue(delivered.get(0).events().isEmpty());
    }

    @Test
    void rejectsNestedBegin() {
        TransactionProcessor processor = new TransactionProcessor(mapper(), tx -> {});
        processor.process(new PgOutputMessage.Begin(100L, 10L, 1));

        assertThrows(IllegalStateException.class,
                () -> processor.process(new PgOutputMessage.Begin(200L, 20L, 2)));
    }

    @Test
    void rejectsCommitWithoutBegin() {
        TransactionProcessor processor = new TransactionProcessor(mapper(), tx -> {});

        assertThrows(IllegalStateException.class,
                () -> processor.process(new PgOutputMessage.Commit(100L, 120L, 10L)));
    }

    @Test
    void rejectsDmlOutsideTransaction() {
        TransactionProcessor processor = new TransactionProcessor(mapper(), tx -> {});
        PgOutputMessage.Insert insert = new PgOutputMessage.Insert(
                REL_ID,
                List.of(ColumnValue.text("1"), ColumnValue.text("Alice"), ColumnValue.text("a@x.com"))
        );

        assertThrows(IllegalStateException.class, () -> processor.process(insert));
    }
}
