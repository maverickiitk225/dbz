package cdc;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end integration test against the local PostgreSQL 16 Docker container:
 * verifies INSERT, multi-statement UPDATE, DELETE, OffsetStore persistence,
 * server-side confirmed_flush_lsn advancement, and clean restart without replay.
 */
class EndToEndCdcTest {

    private static final String URL = "jdbc:postgresql://localhost:5432/cdc";
    private static final String USER = "cdc";
    private static final String PASSWORD = "cdc";

    @TempDir
    Path tempDir;

    @Test
    void streamsOrderedTransactionsAcknowledgesLsnAndResumesWithoutReplay() throws Exception {
        Assumptions.assumeTrue(isLocalPostgresAvailable(), "Local PostgreSQL container not reachable");

        String table = "e2e_cdc_users";
        String pub = "e2e_cdc_pub";
        String slot = "e2e_cdc_slot";
        OffsetStore offsetStore = new OffsetStore(tempDir.resolve(slot + ".lsn"));

        try (Connection sqlConn = DriverManager.getConnection(URL, USER, PASSWORD)) {
            dropTestObjects(sqlConn, table, pub, slot);

            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id SERIAL PRIMARY KEY, name TEXT NOT NULL, email TEXT)");
                stmt.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
                stmt.execute("CREATE PUBLICATION " + pub + " FOR TABLE " + table);
                stmt.execute("SELECT pg_create_logical_replication_slot('" + slot + "', 'pgoutput')");
            }

            // Write 3 transactions:
            // Tx 1: single INSERT
            // Tx 2: multi-statement BEGIN; UPDATE name; UPDATE email; COMMIT;
            // Tx 3: single DELETE
            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("INSERT INTO " + table + " (name, email) VALUES ('Alice', 'alice@example.com')");
            }

            sqlConn.setAutoCommit(false);
            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("UPDATE " + table + " SET name = 'Alicia' WHERE name = 'Alice'");
                stmt.execute("UPDATE " + table + " SET email = 'alicia@example.com' WHERE name = 'Alicia'");
                sqlConn.commit();
            } finally {
                sqlConn.setAutoCommit(true);
            }

            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("DELETE FROM " + table + " WHERE name = 'Alicia'");
            }

            // Session 1: consume all 3 transactions, persist offset, and acknowledge LSN to PostgreSQL.
            List<CommittedTransaction> firstSession = consumeTransactions(slot, pub, offsetStore, 3);
            assertEquals(3, firstSession.size());

            // Verify Tx 1 (INSERT)
            CommittedTransaction tx1 = firstSession.get(0);
            assertEquals(1, tx1.events().size());
            assertEquals(ChangeEvent.Operation.INSERT, tx1.events().get(0).operation());
            assertNull(tx1.events().get(0).before());
            assertEquals("Alice", tx1.events().get(0).after().get("name"));

            // Verify Tx 2 (multi-statement UPDATE, buffered and delivered in WAL order)
            CommittedTransaction tx2 = firstSession.get(1);
            assertEquals(2, tx2.events().size());
            assertEquals(tx2.transactionId(), tx2.events().get(0).transactionId());
            assertEquals(tx2.transactionId(), tx2.events().get(1).transactionId());
            assertEquals("Alice", tx2.events().get(0).before().get("name"));
            assertEquals("Alicia", tx2.events().get(0).after().get("name"));
            assertEquals("alice@example.com", tx2.events().get(1).before().get("email"));
            assertEquals("alicia@example.com", tx2.events().get(1).after().get("email"));

            // Verify Tx 3 (DELETE with REPLICA IDENTITY FULL)
            CommittedTransaction tx3 = firstSession.get(2);
            assertEquals(1, tx3.events().size());
            assertEquals(ChangeEvent.Operation.DELETE, tx3.events().get(0).operation());
            assertEquals("Alicia", tx3.events().get(0).before().get("name"));
            assertEquals("alicia@example.com", tx3.events().get(0).before().get("email"));
            assertNull(tx3.events().get(0).after());

            // Verify OffsetStore persisted Tx 3's endLsn and PostgreSQL advanced confirmed_flush_lsn.
            OptionalLong savedLsn = offsetStore.load();
            assertEquals(OptionalLong.of(tx3.endLsn()), savedLsn);

            long confirmedFlushLsn = queryConfirmedFlushLsn(sqlConn, slot);
            assertTrue(confirmedFlushLsn >= tx3.endLsn(),
                    "Expected confirmed_flush_lsn (" + Lsn.format(confirmedFlushLsn)
                            + ") >= tx3 endLsn (" + Lsn.format(tx3.endLsn()) + ")");

            // Write 1 more transaction AFTER session 1 closed.
            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("INSERT INTO " + table + " (name, email) VALUES ('Bob', NULL)");
            }

            // Session 2 (simulated restart): resume from OffsetStore and verify ONLY Bob arrives (no replay).
            List<CommittedTransaction> secondSession = consumeTransactions(slot, pub, offsetStore, 1);
            assertEquals(1, secondSession.size());

            ChangeEvent bobEvent = secondSession.get(0).events().get(0);
            assertEquals(ChangeEvent.Operation.INSERT, bobEvent.operation());
            assertEquals("Bob", bobEvent.after().get("name"));
            assertTrue(bobEvent.after().containsKey("email"));
            assertNull(bobEvent.after().get("email"));
            assertEquals(OptionalLong.of(secondSession.get(0).endLsn()), offsetStore.load());
        } finally {
            try (Connection cleanup = DriverManager.getConnection(URL, USER, PASSWORD)) {
                dropTestObjects(cleanup, table, pub, slot);
            } catch (SQLException ignored) {
                // Best-effort cleanup
            }
        }
    }

    private static List<CommittedTransaction> consumeTransactions(
            String slot,
            String pub,
            OffsetStore offsetStore,
            int expectedCount
    ) throws Exception {
        Properties props = new Properties();
        PGProperty.USER.set(props, USER);
        PGProperty.PASSWORD.set(props, PASSWORD);
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(props, "9.4");
        PGProperty.REPLICATION.set(props, "database");
        PGProperty.PREFER_QUERY_MODE.set(props, "simple");

        OptionalLong saved = offsetStore.load();
        List<CommittedTransaction> received = new ArrayList<>();

        try (Connection replConn = DriverManager.getConnection(URL, props)) {
            PGConnection pgConn = replConn.unwrap(PGConnection.class);
            var builder = pgConn.getReplicationAPI()
                    .replicationStream()
                    .logical()
                    .withSlotName(slot)
                    .withSlotOption("proto_version", "1")
                    .withSlotOption("publication_names", pub)
                    .withStatusInterval(10, TimeUnit.SECONDS);

            if (saved.isPresent()) {
                builder.withStartPosition(LogSequenceNumber.valueOf(saved.getAsLong()));
            }

            try (PGReplicationStream stream = builder.start()) {
                PgOutputDecoder decoder = new PgOutputDecoder();
                ChangeEventMapper mapper = new ChangeEventMapper(decoder);
                TransactionProcessor processor = new TransactionProcessor(
                        mapper,
                        tx -> {
                            if (!tx.events().isEmpty()) {
                                received.add(tx);
                            }
                            try {
                                offsetStore.save(tx.endLsn());
                            } catch (IOException e) {
                                throw new UncheckedIOException(e);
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
                while (received.size() < expectedCount && System.nanoTime() < deadline) {
                    ByteBuffer buf = stream.readPending();
                    if (buf == null) {
                        TimeUnit.MILLISECONDS.sleep(10);
                        continue;
                    }
                    processor.process(decoder.decode(buf));
                }
            }
        }
        return received;
    }

    private static long queryConfirmedFlushLsn(Connection conn, String slot) throws SQLException {
        String sql = "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, slot);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next(), "Slot should exist in pg_replication_slots");
                return Lsn.parse(rs.getString(1));
            }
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
