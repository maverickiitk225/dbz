package cdc;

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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;

class HeartbeatTest {

    private static final String URL = "jdbc:postgresql://localhost:5432/cdc";
    private static final String USER = "cdc";
    private static final String PASSWORD = "cdc";

    @TempDir
    Path tempDir;

    @Test
    void identifiesHeartbeatTableEvents() {
        ChangeEvent hb = new ChangeEvent(
                ChangeEvent.Operation.UPDATE, "public", HeartbeatWriter.DEFAULT_TABLE, 1, null, Map.of("id", "1")
        );
        ChangeEvent user = new ChangeEvent(
                ChangeEvent.Operation.INSERT, "public", "users", 1, null, Map.of("id", "1")
        );

        assertTrue(HeartbeatWriter.isHeartbeatEvent(hb));
        assertFalse(HeartbeatWriter.isHeartbeatEvent(user));
        assertFalse(HeartbeatWriter.isHeartbeatEvent(null));
    }

    @Test
    void rejectsNonPositiveHeartbeatInterval() {
        assertThrows(IllegalArgumentException.class,
                () -> new HeartbeatWriter(URL, USER, PASSWORD, "cdc_pub", Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new HeartbeatWriter(URL, USER, PASSWORD, "cdc_pub", Duration.ofSeconds(-5)));
    }

    @Test
    void liveHeartbeatAdvancesLocalOffsetAndSlotPastUnpublishedWalWithoutEmittingBusinessEvents() throws Exception {
        Assumptions.assumeTrue(isLocalPostgresAvailable(), "Local PostgreSQL container not reachable");

        String publishedTable = "hb_test_published";
        String unpublishedTable = "hb_test_unpublished";
        String heartbeatTable = "hb_test_heartbeat";
        String pub = "hb_test_pub";
        String slot = "hb_test_slot";
        OffsetStore offsetStore = new OffsetStore(tempDir.resolve(slot + ".lsn"));

        try (Connection sqlConn = DriverManager.getConnection(URL, USER, PASSWORD)) {
            dropTestObjects(sqlConn, publishedTable, unpublishedTable, heartbeatTable, pub, slot);

            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("CREATE TABLE " + publishedTable + " (id SERIAL PRIMARY KEY, name TEXT)");
                stmt.execute("CREATE TABLE " + unpublishedTable + " (id SERIAL PRIMARY KEY, payload TEXT)");
                stmt.execute("CREATE PUBLICATION " + pub + " FOR TABLE " + publishedTable);
                stmt.execute("SELECT pg_create_logical_replication_slot('" + slot + "', 'pgoutput')");
            }

            HeartbeatWriter writer = new HeartbeatWriter(
                    URL, USER, PASSWORD, pub, heartbeatTable, Duration.ofSeconds(10)
            );
            writer.ensureHeartbeatTable();

            try (Statement stmt = sqlConn.createStatement()) {
                stmt.execute("INSERT INTO " + publishedTable + " (name) VALUES ('initial')");
            }

            Properties replProps = new Properties();
            PGProperty.USER.set(replProps, USER);
            PGProperty.PASSWORD.set(replProps, PASSWORD);
            PGProperty.ASSUME_MIN_SERVER_VERSION.set(replProps, "9.4");
            PGProperty.REPLICATION.set(replProps, "database");
            PGProperty.PREFER_QUERY_MODE.set(replProps, "simple");

            List<ChangeEvent> businessEvents = new ArrayList<>();

            try (Connection replConn = DriverManager.getConnection(URL, replProps)) {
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
                    int[] committedCount = {0};

                    TransactionProcessor processor = new TransactionProcessor(
                            mapper,
                            tx -> {
                                committedCount[0]++;
                                for (ChangeEvent event : tx.events()) {
                                    if (!heartbeatTable.equals(event.table())) {
                                        businessEvents.add(event);
                                    }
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

                    // 1. Consume the initial published row.
                    drainUntil(stream, decoder, processor, () -> businessEvents.size() >= 1, 5);
                    assertEquals(1, businessEvents.size());
                    long offsetBeforeUnpublished = offsetStore.load().orElseThrow();
                    long confirmedBeforeUnpublished = queryConfirmedFlushLsn(sqlConn, slot);

                    try (Statement stmt = sqlConn.createStatement()) {
                        stmt.execute("INSERT INTO " + unpublishedTable + " (payload) "
                                + "SELECT repeat('x', 200) FROM generate_series(1, 500)");
                    }
                    long walAfterUnpublished = queryCurrentWalLsn(sqlConn);
                    assertTrue(walAfterUnpublished > offsetBeforeUnpublished,
                            "Unpublished writes must advance PostgreSQL's current WAL LSN");

                    int commitsBeforeIdlePoll = committedCount[0];
                    drainForMillis(stream, decoder, processor, 250);
                    assertEquals(1, businessEvents.size());
                    assertEquals(OptionalLong.of(offsetBeforeUnpublished), offsetStore.load(),
                            "Without a heartbeat, local OffsetStore remains stuck behind unpublished WAL");

                    writer.sendHeartbeat();
                    drainUntil(stream, decoder, processor, () -> committedCount[0] > commitsBeforeIdlePoll, 5);

                    assertEquals(1, businessEvents.size(), "Heartbeat event must be filtered out of business events");
                    long offsetAfterHeartbeat = offsetStore.load().orElseThrow();
                    long confirmedAfterHeartbeat = queryConfirmedFlushLsn(sqlConn, slot);

                    assertTrue(offsetAfterHeartbeat > walAfterUnpublished,
                            "Heartbeat must advance local OffsetStore past the unpublished WAL ("
                                    + Lsn.format(offsetAfterHeartbeat) + " > " + Lsn.format(walAfterUnpublished) + ")");
                    assertTrue(confirmedAfterHeartbeat > confirmedBeforeUnpublished,
                            "Heartbeat must advance PostgreSQL confirmed_flush_lsn ("
                                    + Lsn.format(confirmedAfterHeartbeat) + " > " + Lsn.format(confirmedBeforeUnpublished) + ")");
                }
            }
        } finally {
            try (Connection cleanup = DriverManager.getConnection(URL, USER, PASSWORD)) {
                dropTestObjects(cleanup, publishedTable, unpublishedTable, heartbeatTable, pub, slot);
            } catch (SQLException ignored) {
            }
        }
    }

    private static void drainUntil(
            PGReplicationStream stream,
            PgOutputDecoder decoder,
            TransactionProcessor processor,
            java.util.function.BooleanSupplier condition,
            int timeoutSeconds
    ) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            ByteBuffer buf = stream.readPending();
            if (buf == null) {
                TimeUnit.MILLISECONDS.sleep(10);
                continue;
            }
            processor.process(decoder.decode(buf));
        }
    }

    private static void drainForMillis(
            PGReplicationStream stream,
            PgOutputDecoder decoder,
            TransactionProcessor processor,
            long millis
    ) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        while (System.nanoTime() < deadline) {
            ByteBuffer buf = stream.readPending();
            if (buf == null) {
                TimeUnit.MILLISECONDS.sleep(10);
                continue;
            }
            processor.process(decoder.decode(buf));
        }
    }

    private static long queryCurrentWalLsn(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT pg_current_wal_lsn()::text")) {
            assertTrue(rs.next());
            return Lsn.parse(rs.getString(1));
        }
    }

    private static long queryConfirmedFlushLsn(Connection conn, String slot) throws SQLException {
        String sql = "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, slot);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                return Lsn.parse(rs.getString(1));
            }
        }
    }

    private static void dropTestObjects(
            Connection conn,
            String publishedTable,
            String unpublishedTable,
            String heartbeatTable,
            String pub,
            String slot
    ) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("SELECT pg_drop_replication_slot('" + slot + "') "
                    + "WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '" + slot + "')");
            stmt.execute("DROP PUBLICATION IF EXISTS " + pub);
            stmt.execute("DROP TABLE IF EXISTS " + publishedTable);
            stmt.execute("DROP TABLE IF EXISTS " + unpublishedTable);
            stmt.execute("DROP TABLE IF EXISTS " + heartbeatTable);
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
