package cdc;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Live PostgreSQL 16 integration tests proving:
 * 1. {@code TRUNCATE} ('T') wire decoding (single/multi-table, CASCADE, RESTART IDENTITY).
 * 2. Live schema evolution ({@code ALTER TABLE ADD/DROP/RENAME COLUMN}) mid-stream and
 *    even mid-transaction via automatic {@code pgoutput} {@code Relation} ('R') refreshes.
 */
class TruncateAndSchemaEvolutionTest {

    private static final String URL = "jdbc:postgresql://localhost:5432/cdc";
    private static final String USER = "cdc";
    private static final String PASSWORD = "cdc";

    @Test
    void streamsMultiTableTruncateWithCascadeAndRestartIdentity() throws Exception {
        Assumptions.assumeTrue(isLocalPostgresAvailable(), "Local PostgreSQL container not reachable");

        String parent = "trunc_test_parent";
        String child = "trunc_test_child";
        String pub = "trunc_test_pub";
        String slot = "trunc_test_slot";

        try (Connection sqlConn = DriverManager.getConnection(URL, USER, PASSWORD)) {
            dropObjects(sqlConn, List.of(child, parent), pub, slot);

            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("CREATE TABLE " + parent + " (id SERIAL PRIMARY KEY, label TEXT)");
                stmt.execute("CREATE TABLE " + child + " (id SERIAL PRIMARY KEY, parent_id INT REFERENCES " + parent + "(id))");
                stmt.execute("CREATE PUBLICATION " + pub + " FOR TABLE " + parent + ", " + child);
                stmt.execute("SELECT pg_create_logical_replication_slot('" + slot + "', 'pgoutput')");
            }

            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("INSERT INTO " + parent + " (label) VALUES ('p1')");
                stmt.execute("INSERT INTO " + child + " (parent_id) VALUES (1)");
                stmt.execute("TRUNCATE TABLE " + parent + " RESTART IDENTITY CASCADE");
            }

            List<PgOutputMessage> rawMessages = new ArrayList<>();
            List<CommittedTransaction> txs = consumeTransactions(slot, pub, 3, rawMessages);

            assertEquals(3, txs.size());

            // Verify raw pgoutput 'T' message decoded from real Postgres 16 bytes
            PgOutputMessage.Truncate truncateMsg = rawMessages.stream()
                    .filter(PgOutputMessage.Truncate.class::isInstance)
                    .map(PgOutputMessage.Truncate.class::cast)
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("Expected a decoded Truncate message"));
            assertTrue(truncateMsg.cascade(), "Expected CASCADE flag (bit 0) to be set");
            assertTrue(truncateMsg.restartIdentity(), "Expected RESTART IDENTITY flag (bit 1) to be set");
            assertEquals(2, truncateMsg.relationIds().size(),
                    "CASCADE truncate of parent should include both parent and child relation OIDs");

            // Verify ChangeEvents emitted for the TRUNCATE transaction
            CommittedTransaction truncTx = txs.get(2);
            assertEquals(2, truncTx.events().size());
            assertTrue(truncTx.events().stream().allMatch(e -> e.operation() == ChangeEvent.Operation.TRUNCATE));
            assertTrue(truncTx.events().stream().allMatch(e -> e.before() == null && e.after() == null));
            List<String> truncatedTables = truncTx.events().stream().map(ChangeEvent::table).toList();
            assertTrue(truncatedTables.contains(parent));
            assertTrue(truncatedTables.contains(child));
        } finally {
            try (Connection cleanup = DriverManager.getConnection(URL, USER, PASSWORD)) {
                dropObjects(cleanup, List.of(child, parent), pub, slot);
            } catch (SQLException ignored) {
            }
        }
    }

    @Test
    void handlesLiveAlterTableAddDropAndRenameColumnMidStream() throws Exception {
        Assumptions.assumeTrue(isLocalPostgresAvailable(), "Local PostgreSQL container not reachable");

        String table = "evo_test_users";
        String pub = "evo_test_pub";
        String slot = "evo_test_slot";

        try (Connection sqlConn = DriverManager.getConnection(URL, USER, PASSWORD)) {
            dropObjects(sqlConn, List.of(table), pub, slot);

            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id SERIAL PRIMARY KEY, name TEXT NOT NULL, email TEXT)");
                stmt.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
                stmt.execute("CREATE PUBLICATION " + pub + " FOR TABLE " + table);
                stmt.execute("SELECT pg_create_logical_replication_slot('" + slot + "', 'pgoutput')");
            }

            // Tx 1: initial 3-column schema (id, name, email)
            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("INSERT INTO " + table + " (name, email) VALUES ('Alice', 'alice@example.com')");
            }

            // Tx 2: same-transaction INSERT + ALTER TABLE ADD COLUMN + INSERT
            sqlConn.setAutoCommit(false);
            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("INSERT INTO " + table + " (name, email) VALUES ('BeforeAdd', 'before@example.com')");
                stmt.execute("ALTER TABLE " + table + " ADD COLUMN role TEXT DEFAULT 'member'");
                stmt.execute("INSERT INTO " + table + " (name, email, role) VALUES ('AfterAdd', 'after@example.com', 'admin')");
                sqlConn.commit();
            } finally {
                sqlConn.setAutoCommit(true);
            }

            // Tx 3: DROP COLUMN email + RENAME COLUMN name -> full_name + UPDATE existing row
            sqlConn.setAutoCommit(false);
            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("ALTER TABLE " + table + " DROP COLUMN email");
                stmt.execute("ALTER TABLE " + table + " RENAME COLUMN name TO full_name");
                stmt.execute("UPDATE " + table + " SET full_name = 'Alice Updated' WHERE id = 1");
                sqlConn.commit();
            } finally {
                sqlConn.setAutoCommit(true);
            }

            List<PgOutputMessage> rawMessages = new ArrayList<>();
            List<CommittedTransaction> txs = consumeTransactions(slot, pub, 3, rawMessages);

            assertEquals(3, txs.size());

            // Verify Postgres automatically pushed updated Relation ('R') messages on each schema change
            List<PgOutputMessage.Relation> relations = rawMessages.stream()
                    .filter(PgOutputMessage.Relation.class::isInstance)
                    .map(PgOutputMessage.Relation.class::cast)
                    .toList();
            assertTrue(relations.size() >= 3,
                    "Expected at least 3 Relation messages (initial, after ADD, after DROP+RENAME), got " + relations.size());

            // Tx 1: 3 columns (id, name, email)
            ChangeEvent tx1Event = txs.get(0).events().get(0);
            assertEquals(List.of("id", "name", "email"), List.copyOf(tx1Event.after().keySet()));
            assertEquals("Alice", tx1Event.after().get("name"));

            // Tx 2: event 0 has old 3-column schema; event 1 has new 4-column schema (same tx!)
            List<ChangeEvent> tx2Events = txs.get(1).events();
            assertEquals(2, tx2Events.size());
            assertEquals(List.of("id", "name", "email"), List.copyOf(tx2Events.get(0).after().keySet()));
            assertEquals("BeforeAdd", tx2Events.get(0).after().get("name"));
            assertEquals(List.of("id", "name", "email", "role"), List.copyOf(tx2Events.get(1).after().keySet()));
            assertEquals("AfterAdd", tx2Events.get(1).after().get("name"));
            assertEquals("admin", tx2Events.get(1).after().get("role"));

            // Tx 3: dropped email, renamed name -> full_name, backfilled default role='member'
            ChangeEvent tx3Event = txs.get(2).events().get(0);
            assertEquals(ChangeEvent.Operation.UPDATE, tx3Event.operation());
            assertEquals(List.of("id", "full_name", "role"), List.copyOf(tx3Event.before().keySet()));
            assertEquals(List.of("id", "full_name", "role"), List.copyOf(tx3Event.after().keySet()));
            assertEquals("Alice", tx3Event.before().get("full_name"));
            assertEquals("member", tx3Event.before().get("role"));
            assertEquals("Alice Updated", tx3Event.after().get("full_name"));
            assertEquals("member", tx3Event.after().get("role"));
        } finally {
            try (Connection cleanup = DriverManager.getConnection(URL, USER, PASSWORD)) {
                dropObjects(cleanup, List.of(table), pub, slot);
            } catch (SQLException ignored) {
            }
        }
    }

    private static List<CommittedTransaction> consumeTransactions(
            String slot,
            String pub,
            int expectedNonEmptyTxs,
            List<PgOutputMessage> rawMessagesOut
    ) throws Exception {
        Properties props = new Properties();
        PGProperty.USER.set(props, USER);
        PGProperty.PASSWORD.set(props, PASSWORD);
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(props, "9.4");
        PGProperty.REPLICATION.set(props, "database");
        PGProperty.PREFER_QUERY_MODE.set(props, "simple");

        List<CommittedTransaction> received = new ArrayList<>();

        try (Connection replConn = DriverManager.getConnection(URL, props)) {
            PGConnection pgConn = replConn.unwrap(PGConnection.class);
            try (PGReplicationStream stream = pgConn.getReplicationAPI()
                    .replicationStream()
                    .logical()
                    .withSlotName(slot)
                    .withSlotOption("proto_version", "1")
                    .withSlotOption("publication_names", pub)
                    .withStatusInterval(10, TimeUnit.SECONDS)
                    .start()) {

                PgOutputDecoder decoder = new PgOutputDecoder();
                ChangeEventMapper mapper = new ChangeEventMapper(decoder);
                TransactionProcessor processor = new TransactionProcessor(
                        mapper,
                        tx -> {
                            if (!tx.events().isEmpty()) {
                                received.add(tx);
                            }
                            LogSequenceNumber ackLsn = LogSequenceNumber.valueOf(tx.endLsn());
                            stream.setAppliedLSN(ackLsn);
                            stream.setFlushedLSN(ackLsn);
                            try {
                                stream.forceUpdateStatus();
                            } catch (SQLException e) {
                                throw new RuntimeException(e);
                            }
                        }
                );

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (received.size() < expectedNonEmptyTxs && System.nanoTime() < deadline) {
                    ByteBuffer buf = stream.readPending();
                    if (buf == null) {
                        TimeUnit.MILLISECONDS.sleep(10);
                        continue;
                    }
                    PgOutputMessage decoded = decoder.decode(buf);
                    rawMessagesOut.add(decoded);
                    processor.process(decoded);
                }
            }
        }
        return received;
    }

    private static void dropObjects(Connection conn, List<String> tables, String pub, String slot) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("SELECT pg_drop_replication_slot('" + slot + "') "
                    + "WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '" + slot + "')");
            stmt.execute("DROP PUBLICATION IF EXISTS " + pub);
            for (String table : tables) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
            }
        }
    }

    private static boolean isLocalPostgresAvailable() {
        try (Connection conn = DriverManager.getConnection(URL, USER, PASSWORD)) {
            return conn.isValid(2);
        } catch (SQLException e) {
            return false;
        }
    }
}
