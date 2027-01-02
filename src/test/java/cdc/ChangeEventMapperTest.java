package cdc;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class ChangeEventMapperTest {

    private static final int REL_ID = 16385;

    private static RelationMetadata usersRelation(char replicaIdentity) {
        return new RelationMetadata(
                REL_ID,
                "public",
                "users",
                replicaIdentity,
                List.of(
                        new RelationMetadata.ColumnMetadata("id", 23, -1, true),
                        new RelationMetadata.ColumnMetadata("name", 25, -1, false),
                        new RelationMetadata.ColumnMetadata("email", 25, -1, false)
                )
        );
    }

    @Test
    void mapsInsertWithSqlNullDistinctFromMissing() {
        ChangeEventMapper mapper = new ChangeEventMapper(id -> id == REL_ID ? usersRelation('f') : null);

        PgOutputMessage.Insert insert = new PgOutputMessage.Insert(
                REL_ID,
                List.of(ColumnValue.text("1"), ColumnValue.text("Alice"), ColumnValue.nullValue())
        );

        ChangeEvent event = mapper.map(insert, 1024).orElseThrow();
        assertEquals(ChangeEvent.Operation.INSERT, event.operation());
        assertEquals("public", event.schema());
        assertEquals("users", event.table());
        assertEquals(1024, event.transactionId());
        assertNull(event.before());
        assertEquals("1", event.after().get("id"));
        assertEquals("Alice", event.after().get("name"));
        assertTrue(event.after().containsKey("email"));
        assertNull(event.after().get("email"));
    }

    @Test
    void mapsUpdateWithFullReplicaIdentityAndUnchangedToast() {
        ChangeEventMapper mapper = new ChangeEventMapper(id -> id == REL_ID ? usersRelation('f') : null);

        PgOutputMessage.Update update = new PgOutputMessage.Update(
                REL_ID,
                'O',
                List.of(ColumnValue.text("1"), ColumnValue.text("Alice"), ColumnValue.text("alice@example.com")),
                List.of(ColumnValue.text("1"), ColumnValue.text("Bob"), ColumnValue.unchangedToast())
        );

        ChangeEvent event = mapper.map(update, 1025).orElseThrow();
        assertEquals(ChangeEvent.Operation.UPDATE, event.operation());
        assertEquals(Map.of("id", "1", "name", "Alice", "email", "alice@example.com"), event.before());
        assertEquals("1", event.after().get("id"));
        assertEquals("Bob", event.after().get("name"));
        assertEquals(ChangeEventMapper.UNCHANGED_TOAST_PLACEHOLDER, event.after().get("email"));
    }

    @Test
    void mapsUpdateWithDefaultReplicaIdentityAndNoOldTuple() {
        ChangeEventMapper mapper = new ChangeEventMapper(id -> id == REL_ID ? usersRelation('d') : null);

        PgOutputMessage.Update update = new PgOutputMessage.Update(
                REL_ID,
                (char) 0,
                null,
                List.of(ColumnValue.text("1"), ColumnValue.text("Bob"), ColumnValue.text("bob@example.com"))
        );

        ChangeEvent event = mapper.map(update, 1026).orElseThrow();
        assertNull(event.before());
        assertEquals(Map.of("id", "1", "name", "Bob", "email", "bob@example.com"), event.after());
    }

    @Test
    void mapsDeleteWithKeyOnlyTupleOmittingUnavailableNonKeyColumns() {
        ChangeEventMapper mapper = new ChangeEventMapper(id -> id == REL_ID ? usersRelation('d') : null);

        // Under REPLICA IDENTITY DEFAULT, Postgres sends 'n' in non-key slots for a 'K' tuple.
        // Those values are unavailable (not logged), NOT SQL NULL.
        PgOutputMessage.Delete delete = new PgOutputMessage.Delete(
                REL_ID,
                'K',
                List.of(ColumnValue.text("1"), ColumnValue.nullValue(), ColumnValue.nullValue())
        );

        ChangeEvent event = mapper.map(delete, 1027).orElseThrow();
        assertEquals(ChangeEvent.Operation.DELETE, event.operation());
        assertNull(event.after());
        assertEquals(Map.of("id", "1"), event.before());
        assertFalse(event.before().containsKey("name"));
        assertFalse(event.before().containsKey("email"));
    }

    @Test
    void mapsDeleteWithFullReplicaIdentityIncludingAllColumns() {
        ChangeEventMapper mapper = new ChangeEventMapper(id -> id == REL_ID ? usersRelation('f') : null);

        PgOutputMessage.Delete delete = new PgOutputMessage.Delete(
                REL_ID,
                'O',
                List.of(ColumnValue.text("1"), ColumnValue.text("Alice"), ColumnValue.nullValue())
        );

        ChangeEvent event = mapper.map(delete, 1028).orElseThrow();
        assertEquals("1", event.before().get("id"));
        assertEquals("Alice", event.before().get("name"));
        assertTrue(event.before().containsKey("email"));
        assertNull(event.before().get("email"));
        assertNull(event.after());
    }

    @Test
    void mapsMultiTableTruncateToOneEventPerRelation() {
        RelationMetadata orders = new RelationMetadata(
                16390,
                "public",
                "orders",
                'd',
                List.of(new RelationMetadata.ColumnMetadata("id", 23, -1, true))
        );
        ChangeEventMapper mapper = new ChangeEventMapper(id -> switch (id) {
            case REL_ID -> usersRelation('f');
            case 16390 -> orders;
            default -> null;
        });

        PgOutputMessage.Truncate truncate = new PgOutputMessage.Truncate(true, true, List.of(REL_ID, 16390));
        List<ChangeEvent> events = mapper.mapAll(truncate, 1029);

        assertEquals(2, events.size());
        assertEquals(ChangeEvent.Operation.TRUNCATE, events.get(0).operation());
        assertEquals("public", events.get(0).schema());
        assertEquals("users", events.get(0).table());
        assertEquals(1029, events.get(0).transactionId());
        assertNull(events.get(0).before());
        assertNull(events.get(0).after());

        assertEquals(ChangeEvent.Operation.TRUNCATE, events.get(1).operation());
        assertEquals("orders", events.get(1).table());
        assertNull(events.get(1).before());
        assertNull(events.get(1).after());
    }

    @Test
    void ignoresNonDmlMessages() {
        ChangeEventMapper mapper = new ChangeEventMapper(id -> usersRelation('f'));

        assertEquals(Optional.empty(), mapper.map(new PgOutputMessage.Begin(100L, 200L, 10), 10));
        assertEquals(Optional.empty(), mapper.map(new PgOutputMessage.Commit(100L, 120L, 200L), 10));
        assertEquals(Optional.empty(), mapper.map(new PgOutputMessage.Relation(usersRelation('f')), 10));
        assertEquals(Optional.empty(), mapper.map(new PgOutputMessage.Skipped('O', "Origin"), 10));
        assertEquals(List.of(), mapper.mapAll(new PgOutputMessage.Skipped('O', "Origin"), 10));
    }

    @Test
    void throwsIfRelationMetadataMissing() {
        ChangeEventMapper mapper = new ChangeEventMapper(id -> null);
        PgOutputMessage.Insert insert = new PgOutputMessage.Insert(REL_ID, List.of(ColumnValue.text("1")));

        assertThrows(IllegalStateException.class, () -> mapper.map(insert, 1));
    }
}
