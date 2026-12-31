package cdc;

import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Phase 2: Minimal PostgreSQL logical replication client.
 *
 * <p>Opens a {@code replication=database} connection, attaches to an existing
 * {@code pgoutput} slot, and dumps the raw message bytes before any decoding.
 */
public class ReplicationClient {

    private static final String URL = "jdbc:postgresql://localhost:5432/cdc";
    private static final String USER = "cdc";
    private static final String PASSWORD = "cdc";
    private static final String SLOT_NAME = "cdc_slot";
    private static final String PUBLICATION_NAME = "cdc_pub";

    public static void main(String[] args) throws Exception {
        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch stopped = new CountDownLatch(1);

        // Wait for the main loop to close the stream & connection cleanly on Ctrl+C.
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

        try (Connection conn = DriverManager.getConnection(URL, props)) {
            PGConnection pgConn = conn.unwrap(PGConnection.class);

            // Switches the connection into CopyBoth streaming mode on cdc_slot.
            try (PGReplicationStream stream = pgConn.getReplicationAPI()
                    .replicationStream()
                    .logical()
                    .withSlotName(SLOT_NAME)
                    .withSlotOption("proto_version", "1")
                    .withSlotOption("publication_names", PUBLICATION_NAME)
                    .withStatusInterval(10, TimeUnit.SECONDS)
                    .start()) {

                PgOutputDecoder decoder = new PgOutputDecoder();
                ChangeEventMapper mapper = new ChangeEventMapper(decoder);
                TransactionProcessor processor = new TransactionProcessor(
                        mapper,
                        ReplicationClient::printTransaction
                );
                boolean printRaw = args.length > 0 && "--raw".equals(args[0]);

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

                    // Intentionally NOT calling stream.setFlushedLSN(lsn) yet.
                    // Next step: add OffsetStore + LSN acknowledgement after consumer delivery.
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            stopped.countDown();
            System.out.println("Replication client stopped.");
        }
    }

    private static void printTransaction(CommittedTransaction tx) {
        if (tx.events().isEmpty()) {
            return;
        }
        System.out.printf("=== Transaction %d committed (%d event%s, endLsn=%s) ===%n",
                tx.transactionId(),
                tx.events().size(),
                tx.events().size() == 1 ? "" : "s",
                Lsn.format(tx.endLsn()));
        for (ChangeEvent event : tx.events()) {
            System.out.println(event.toJson());
        }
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
