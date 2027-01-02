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

    @Test
    void buffersMultiTableTruncateInsideTransaction() {
        RelationMetadata orders = new RelationMetadata(
                16390,
                "public",
                "orders",
                'd',
                List.of(new RelationMetadata.ColumnMetadata("id", 23, -1, true))
        );
        ChangeEventMapper multiMapper = new ChangeEventMapper(id -> switch (id) {
            case REL_ID -> usersRelation();
            case 16390 -> orders;
            default -> null;
        });

        List<CommittedTransaction> delivered = new ArrayList<>();
        TransactionProcessor processor = new TransactionProcessor(multiMapper, delivered::add);

        processor.process(new PgOutputMessage.Begin(100L, 10L, 77));
        processor.process(new PgOutputMessage.Truncate(true, false, List.of(REL_ID, 16390)));
        assertEquals(2, processor.bufferedEventCount());

        processor.process(new PgOutputMessage.Commit(100L, 120L, 10L));
        assertEquals(1, delivered.size());
        assertEquals(2, delivered.get(0).events().size());
        assertEquals(ChangeEvent.Operation.TRUNCATE, delivered.get(0).events().get(0).operation());
        assertEquals("users", delivered.get(0).events().get(0).table());
        assertEquals(ChangeEvent.Operation.TRUNCATE, delivered.get(0).events().get(1).operation());
        assertEquals("orders", delivered.get(0).events().get(1).table());
    }

    @Test
    void preservesPointInTimeSchemaWhenRelationChangesMidTransaction() {
        // Simulates: BEGIN; INSERT (3 cols); ALTER TABLE ADD COLUMN role; INSERT (4 cols); COMMIT;
        // Because TransactionProcessor maps eagerly as each DML arrives, updating the relation cache
        // mid-transaction does not corrupt earlier events in the same transaction.
        final RelationMetadata[] current = {usersRelation()};
        RelationMetadata evolved = new RelationMetadata(
                REL_ID,
                "public",
                "users",
                'f',
                List.of(
                        new RelationMetadata.ColumnMetadata("id", 23, -1, true),
                        new RelationMetadata.ColumnMetadata("name", 25, -1, false),
                        new RelationMetadata.ColumnMetadata("email", 25, -1, false),
                        new RelationMetadata.ColumnMetadata("role", 25, -1, false)
                )
        );
        ChangeEventMapper dynamicMapper = new ChangeEventMapper(id -> id == REL_ID ? current[0] : null);

        List<CommittedTransaction> delivered = new ArrayList<>();
        TransactionProcessor processor = new TransactionProcessor(dynamicMapper, delivered::add);

        processor.process(new PgOutputMessage.Begin(100L, 10L, 88));
        processor.process(new PgOutputMessage.Relation(current[0]));
        processor.process(new PgOutputMessage.Insert(
                REL_ID,
                List.of(ColumnValue.text("1"), ColumnValue.text("BeforeDDL"), ColumnValue.text("a@x.com"))
        ));

        // New Relation message arrives mid-transaction after ALTER TABLE ADD COLUMN
        current[0] = evolved;
        processor.process(new PgOutputMessage.Relation(evolved));
        processor.process(new PgOutputMessage.Insert(
                REL_ID,
                List.of(
                        ColumnValue.text("2"),
                        ColumnValue.text("AfterDDL"),
                        ColumnValue.text("b@x.com"),
                        ColumnValue.text("admin")
                )
        ));
        processor.process(new PgOutputMessage.Commit(100L, 150L, 10L));

        assertEquals(1, delivered.size());
        List<ChangeEvent> events = delivered.get(0).events();
        assertEquals(2, events.size());
        assertFalse(events.get(0).after().containsKey("role"));
        assertEquals("BeforeDDL", events.get(0).after().get("name"));
        assertEquals("AfterDDL", events.get(1).after().get("name"));
        assertEquals("admin", events.get(1).after().get("role"));
    }
}
