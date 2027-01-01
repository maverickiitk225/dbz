package cdc;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.replication.PGReplicationStream;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SnapshotterTest {

    private static final String URL = "jdbc:postgresql://localhost:5432/cdc";
    private static final String USER = "cdc";
    private static final String PASSWORD = "cdc";

    @Test
    void validatesSnapshotIdentifiers() {
        assertDoesNotThrow(() -> Snapshotter.validateSnapshotName("00000003-00000014-1"));
        assertThrows(IllegalArgumentException.class, () -> Snapshotter.validateSnapshotName(null));
        assertThrows(IllegalArgumentException.class, () -> Snapshotter.validateSnapshotName(""));
        assertThrows(IllegalArgumentException.class, () -> Snapshotter.validateSnapshotName("abc'; DROP TABLE users;--"));
    }

    @Test
    void quotesIdentifiersSafely() {
        assertEquals("\"users\"", Snapshotter.quoteIdentifier("users"));
        assertEquals("\"my\"\"table\"", Snapshotter.quoteIdentifier("my\"table"));
    }

    @Test
    void formatsSnapshotReadEventAsJson() {
        ChangeEvent read = new ChangeEvent(
                ChangeEvent.Operation.READ,
                "public",
                "users",
                0,
                null,
                Map.of("id", "1")
        );
        String json = read.toJson();
        assertTrue(json.contains("\"operation\": \"READ\""));
        assertTrue(json.contains("\"before\": null"));
        assertTrue(json.contains("\"after\": {\"id\": \"1\"}"));
    }

    @Test
    void liveSnapshotAndWalHandoffHasZeroGapsAndZeroDuplicates() throws Exception {
        Assumptions.assumeTrue(isLocalPostgresAvailable(), "Local PostgreSQL container not reachable");

        String table = "snapshot_handoff_test";
        String pub = "snapshot_handoff_pub";
        String slot = "snapshot_handoff_slot";

        try (Connection setupConn = DriverManager.getConnection(URL, USER, PASSWORD)) {
            dropTestObjects(setupConn, table, pub, slot);

            try (Statement stmt = setupConn.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT, note TEXT)");
                stmt.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
                stmt.execute("INSERT INTO " + table + " VALUES (1, 'Alice', NULL), (2, 'Bob', 'existing')");
                stmt.execute("CREATE PUBLICATION " + pub + " FOR TABLE " + table);
            }

            Properties replProps = new Properties();
            PGProperty.USER.set(replProps, USER);
            PGProperty.PASSWORD.set(replProps, PASSWORD);
            PGProperty.ASSUME_MIN_SERVER_VERSION.set(replProps, "9.4");
            PGProperty.REPLICATION.set(replProps, "database");
            PGProperty.PREFER_QUERY_MODE.set(replProps, "simple");

            List<ChangeEvent> snapshotEvents = new ArrayList<>();
            List<CommittedTransaction> walTransactions = new ArrayList<>();

            try (Connection replConn = DriverManager.getConnection(URL, replProps)) {
                PGConnection pgConn = replConn.unwrap(PGConnection.class);
                Snapshotter snapshotter = new Snapshotter(URL, USER, PASSWORD, slot, pub);

                // Run concurrent writes AFTER the exported snapshot is bound, BEFORE the SELECT runs.
                // Those writes must NOT appear in the snapshot, and MUST appear in WAL after handoff.
                Snapshotter.SnapshotResult result = snapshotter.takeSnapshot(
                        pgConn,
                        snapshotEvents::add,
                        () -> runConcurrentWrites(table)
                );

                // 1. Snapshot saw ONLY the frozen pre-snapshot state (Alice + Bob, with Alice unchanged).
                assertEquals(2, result.eventCount());
                assertEquals(2, snapshotEvents.size());
                assertTrue(snapshotEvents.stream().allMatch(e -> e.operation() == ChangeEvent.Operation.READ));

                ChangeEvent alice = snapshotEvents.stream()
                        .filter(e -> "1".equals(e.after().get("id")))
                        .findFirst().orElseThrow();
                assertEquals("Alice", alice.after().get("name"));
                assertTrue(alice.after().containsKey("note"));
                assertNull(alice.after().get("note"));

                ChangeEvent bob = snapshotEvents.stream()
                        .filter(e -> "2".equals(e.after().get("id")))
                        .findFirst().orElseThrow();
                assertEquals("Bob", bob.after().get("name"));
                assertEquals("existing", bob.after().get("note"));

                // 2. Seamless WAL handoff starting at consistentPoint receives BOTH concurrent writes
                //    (and does NOT replay the pre-snapshot inserts of Alice & Bob).
                try (PGReplicationStream stream = pgConn.getReplicationAPI()
                        .replicationStream()
                        .logical()
                        .withSlotName(slot)
                        .withStartPosition(result.consistentPoint())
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
                                    walTransactions.add(tx);
                                }
                            }
                    );

                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (walTransactions.size() < 2 && System.nanoTime() < deadline) {
                        ByteBuffer buf = stream.readPending();
                        if (buf == null) {
                            TimeUnit.MILLISECONDS.sleep(10);
                            continue;
                        }
                        processor.process(decoder.decode(buf));
                    }
                }
            }

            assertEquals(2, walTransactions.size(), "Expected exactly the 2 concurrent WAL transactions");

            // First concurrent write: INSERT (3, 'Charlie', 'during-snapshot')
            ChangeEvent insertCharlie = walTransactions.get(0).events().get(0);
            assertEquals(ChangeEvent.Operation.INSERT, insertCharlie.operation());
            assertEquals("3", insertCharlie.after().get("id"));
            assertEquals("Charlie", insertCharlie.after().get("name"));

            // Second concurrent write: UPDATE id=1 Alice -> Alicia
            ChangeEvent updateAlice = walTransactions.get(1).events().get(0);
            assertEquals(ChangeEvent.Operation.UPDATE, updateAlice.operation());
            assertEquals("Alice", updateAlice.before().get("name"));
            assertEquals("Alicia", updateAlice.after().get("name"));
        } finally {
            try (Connection cleanup = DriverManager.getConnection(URL, USER, PASSWORD)) {
                dropTestObjects(cleanup, table, pub, slot);
            } catch (SQLException ignored) {
                // Best-effort cleanup
            }
        }
    }

    private static void runConcurrentWrites(String table) {
        try (Connection writer = DriverManager.getConnection(URL, USER, PASSWORD);
             Statement stmt = writer.createStatement()) {
            stmt.execute("INSERT INTO " + table + " VALUES (3, 'Charlie', 'during-snapshot')");
            stmt.execute("UPDATE " + table + " SET name = 'Alicia' WHERE id = 1");
        } catch (SQLException e) {
            throw new RuntimeException("Concurrent write failed", e);
        }
    }

    private static void dropTestObjects(Connection conn, String table, String pub, String slot) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("SELECT pg_drop_replication_slot('" + slot + "') "
                    + "WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '" + slot + "')");
            stmt.execute("DROP PUBLICATION IF EXISTS " + pub);
            stmt.execute("DROP TABLE IF EXISTS " + table);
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
