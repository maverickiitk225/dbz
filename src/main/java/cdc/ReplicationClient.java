package cdc;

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
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * End-to-end PostgreSQL logical replication CDC client:
 * streams {@code pgoutput} messages, decodes them, groups by transaction,
 * delivers committed transactions to the consumer, persists the offset locally,
 * and acknowledges {@code endLsn} back to PostgreSQL.
 */
public class ReplicationClient {

    private static final String URL = "jdbc:postgresql://localhost:5432/cdc";
    private static final String USER = "cdc";
    private static final String PASSWORD = "cdc";
    private static final String SLOT_NAME = "cdc_slot";
    private static final String PUBLICATION_NAME = "cdc_pub";
    private static final Path OFFSET_PATH = Path.of("data", SLOT_NAME + ".lsn");

    public static void main(String[] args) throws Exception {
        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch stopped = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nShutting down replication client...");
            running.set(false);
            try {
                stopped.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "cdc-shutdown"));

        Properties props = new Properties();
        PGProperty.USER.set(props, USER);
        PGProperty.PASSWORD.set(props, PASSWORD);
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(props, "9.4");
        // Tells PostgreSQL's postmaster to spawn a logical walsender backend.
        PGProperty.REPLICATION.set(props, "database");
        // Replication commands only work over the simple query protocol.
        PGProperty.PREFER_QUERY_MODE.set(props, "simple");

        OffsetStore offsetStore = new OffsetStore(OFFSET_PATH);
        OptionalLong savedLsn = offsetStore.load();
        boolean printRaw = hasFlag(args, "--raw");
        boolean skipSnapshot = hasFlag(args, "--no-snapshot");
        boolean skipHeartbeat = hasFlag(args, "--no-heartbeat");

        HeartbeatWriter heartbeat = skipHeartbeat
                ? null
                : new HeartbeatWriter(URL, USER, PASSWORD, PUBLICATION_NAME, Duration.ofSeconds(10));
        if (heartbeat != null) {
            heartbeat.ensureHeartbeatTable();
        }

        try (Connection conn = DriverManager.getConnection(URL, props);
             HeartbeatWriter activeHeartbeat = heartbeat) {
            PGConnection pgConn = conn.unwrap(PGConnection.class);

            LogSequenceNumber startPosition = null;
            if (savedLsn.isPresent()) {
                startPosition = LogSequenceNumber.valueOf(savedLsn.getAsLong());
                System.out.printf("Resuming from saved LSN %s (%s)%n", startPosition.asString(), offsetStore.path());
            } else if (!skipSnapshot) {
                Snapshotter snapshotter = new Snapshotter(URL, USER, PASSWORD, SLOT_NAME, PUBLICATION_NAME);
                System.out.printf("No saved offset found. Taking consistent initial snapshot of publication '%s'...%n",
                        PUBLICATION_NAME);

                Snapshotter.SnapshotResult snapshot = snapshotter.takeSnapshot(
                        pgConn,
                        event -> System.out.println(event.toJson())
                );
                startPosition = snapshot.consistentPoint();

                // Persist consistentPoint only after the snapshot finishes cleanly (at-least-once).
                offsetStore.save(startPosition.asLong());
                System.out.printf("=== Snapshot complete (%d row%s, snapshot=%s, handoff LSN=%s) ===%n",
                        snapshot.eventCount(),
                        snapshot.eventCount() == 1 ? "" : "s",
                        snapshot.snapshotName(),
                        startPosition.asString());
            }

            var streamBuilder = pgConn.getReplicationAPI()
                    .replicationStream()
                    .logical()
                    .withSlotName(SLOT_NAME)
                    .withSlotOption("proto_version", "1")
                    .withSlotOption("publication_names", PUBLICATION_NAME)
                    .withStatusInterval(10, TimeUnit.SECONDS);

            if (startPosition != null) {
                streamBuilder.withStartPosition(startPosition);
            }

            try (PGReplicationStream stream = streamBuilder.start()) {
                if (activeHeartbeat != null) {
                    activeHeartbeat.start();
                }

                PgOutputDecoder decoder = new PgOutputDecoder();
                ChangeEventMapper mapper = new ChangeEventMapper(decoder);
                TransactionProcessor processor = new TransactionProcessor(
                        mapper,
                        tx -> handleCommittedTransaction(tx, offsetStore, stream, printRaw)
                );

                System.out.printf("Connected to slot '%s' (publication '%s'). Waiting for WAL messages...%n",
                        SLOT_NAME, PUBLICATION_NAME);

                while (running.get()) {
                    // Non-blocking read: lets us check `running` frequently while still
                    // letting pgJDBC send periodic keepalive/status updates.
                    ByteBuffer buffer = stream.readPending();
                    if (buffer == null) {
                        TimeUnit.MILLISECONDS.sleep(20);
                        continue;
                    }

                    LogSequenceNumber lsn = stream.getLastReceiveLSN();
                    if (printRaw) {
                        // Always read from position()..limit(); never index buffer.array() from 0.
                        byte[] payload = new byte[buffer.remaining()];
                        buffer.duplicate().get(payload);
                        printRawMessage(lsn, payload);
                    }

                    PgOutputMessage decoded = decoder.decode(buffer);
                    if (printRaw) {
                        System.out.printf("[LSN %s] %s%n", lsn.asString(), decoded);
                    }

                    processor.process(decoded);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            stopped.countDown();
            System.out.println("Replication client stopped.");
        }
    }

    /**
     * At-least-once delivery sequence:
     * 1. Deliver non-heartbeat events from the committed transaction to the consumer.
     * 2. Persist endLsn locally to OffsetStore (even for heartbeat-only transactions).
     * 3. Acknowledge endLsn back to PostgreSQL so confirmed_flush_lsn & restart_lsn advance.
     */
    private static void handleCommittedTransaction(
            CommittedTransaction tx,
            OffsetStore offsetStore,
            PGReplicationStream stream,
            boolean printRaw
    ) {
        List<ChangeEvent> businessEvents = tx.events().stream()
                .filter(e -> !HeartbeatWriter.isHeartbeatEvent(e))
                .toList();

        if (!businessEvents.isEmpty()) {
            printTransaction(tx, businessEvents);
        } else if (printRaw && tx.events().stream().anyMatch(HeartbeatWriter::isHeartbeatEvent)) {
            System.out.printf("[Heartbeat] tx=%d advanced LSN to %s%n",
                    tx.transactionId(), Lsn.format(tx.endLsn()));
        }

        try {
            offsetStore.save(tx.endLsn());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to save offset " + Lsn.format(tx.endLsn()), e);
        }

        LogSequenceNumber ackLsn = LogSequenceNumber.valueOf(tx.endLsn());
        stream.setAppliedLSN(ackLsn);
        stream.setFlushedLSN(ackLsn);
        try {
            stream.forceUpdateStatus();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to acknowledge LSN " + ackLsn.asString(), e);
        }
    }

    private static void printTransaction(CommittedTransaction tx, List<ChangeEvent> events) {
        System.out.printf("=== Transaction %d committed (%d event%s, endLsn=%s) ===%n",
                tx.transactionId(),
                events.size(),
                events.size() == 1 ? "" : "s",
                Lsn.format(tx.endLsn()));
        for (ChangeEvent event : events) {
            System.out.println(event.toJson());
        }
    }

    private static boolean hasFlag(String[] args, String flag) {
        for (String arg : args) {
            if (flag.equals(arg)) {
                return true;
            }
        }
        return false;
    }

    private static void printRawMessage(LogSequenceNumber lsn, byte[] payload) {
        if (payload.length == 0) {
            System.out.printf("[LSN %s] <empty message>%n", lsn.asString());
            return;
        }

        char type = (char) payload[0];
        StringBuilder hex = new StringBuilder();
        StringBuilder ascii = new StringBuilder();

        for (byte b : payload) {
            int unsigned = b & 0xFF;
            hex.append(String.format("%02x ", unsigned));
            ascii.append((unsigned >= 32 && unsigned < 127) ? (char) unsigned : '.');
        }

        System.out.printf("[LSN %s] type='%c' (%d bytes)%n  hex  : %s%n  ascii: %s%n",
                lsn.asString(), type, payload.length, hex.toString().trim(), ascii);
    }
}
