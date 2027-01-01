package cdc;

import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.ReplicationSlotInfo;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/**
 * Performs a consistent initial snapshot of all tables in a PostgreSQL publication
 * and returns the exact WAL {@code consistentPoint} LSN for a zero-gap, zero-duplicate
 * handoff to logical replication streaming.
 *
 * <p>How it works:
 * <ol>
 *   <li>Create the logical replication slot on the replication connection. PostgreSQL
 *       exports a transaction snapshot ({@code snapshotName}) frozen at the slot's
 *       {@code consistentPoint} LSN.</li>
 *   <li>Keep the replication connection open and idle (executing any command on it
 *       would invalidate the exported snapshot).</li>
 *   <li>Open a separate normal SQL connection in {@code REPEATABLE READ READ ONLY} mode
 *       and run {@code SET TRANSACTION SNAPSHOT '<snapshotName>'}.</li>
 *   <li>Read all rows from every table in the publication and emit {@link ChangeEvent.Operation#READ}
 *       events.</li>
 *   <li>Close the snapshot transaction and hand {@code consistentPoint} to
 *       {@code START_REPLICATION ... withStartPosition(consistentPoint)}.</li>
 * </ol>
 */
public class Snapshotter {

    private static final String SQLSTATE_DUPLICATE_OBJECT = "42710";
    private static final Pattern VALID_SNAPSHOT_ID = Pattern.compile("^[0-9A-Fa-f-]+$");

    private final String jdbcUrl;
    private final String user;
    private final String password;
    private final String slotName;
    private final String publicationName;

    public record SnapshotResult(
            LogSequenceNumber consistentPoint,
            String snapshotName,
            int eventCount
    ) {
    }

    public Snapshotter(
            String jdbcUrl,
            String user,
            String password,
            String slotName,
            String publicationName
    ) {
        this.jdbcUrl = Objects.requireNonNull(jdbcUrl, "jdbcUrl must not be null");
        this.user = Objects.requireNonNull(user, "user must not be null");
        this.password = Objects.requireNonNull(password, "password must not be null");
        this.slotName = Objects.requireNonNull(slotName, "slotName must not be null");
        this.publicationName = Objects.requireNonNull(publicationName, "publicationName must not be null");
    }

    public SnapshotResult takeSnapshot(
            PGConnection replConn,
            Consumer<ChangeEvent> eventConsumer
    ) throws SQLException {
        return takeSnapshot(replConn, eventConsumer, () -> {});
    }

    /**
     * Package-private overload with an {@code afterSnapshotBound} hook (used in tests
     * to run concurrent writes while the exported snapshot transaction is open).
     */
    SnapshotResult takeSnapshot(
            PGConnection replConn,
            Consumer<ChangeEvent> eventConsumer,
            Runnable afterSnapshotBound
    ) throws SQLException {
        Objects.requireNonNull(replConn, "replConn must not be null");
        Objects.requireNonNull(eventConsumer, "eventConsumer must not be null");

        ReplicationSlotInfo slotInfo = createFreshLogicalSlot(replConn);
        LogSequenceNumber consistentPoint = slotInfo.getConsistentPoint();
        String snapshotName = slotInfo.getSnapshotName();
        validateSnapshotName(snapshotName);

        int count = 0;
        try (Connection sqlConn = DriverManager.getConnection(jdbcUrl, user, password)) {
            sqlConn.setAutoCommit(false);
            sqlConn.setReadOnly(true);
            sqlConn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);

            try (Statement stmt = sqlConn.createStatement()) {
                // Must be the first statement in the REPEATABLE READ transaction before any query.
                stmt.execute("SET TRANSACTION SNAPSHOT '" + snapshotName + "'");
            }

            afterSnapshotBound.run();

            List<TableId> tables = findPublishedTables(sqlConn, publicationName);
            for (TableId table : tables) {
                count += snapshotTable(sqlConn, table, eventConsumer);
            }

            sqlConn.commit();
        }

        return new SnapshotResult(consistentPoint, snapshotName, count);
    }

    private ReplicationSlotInfo createFreshLogicalSlot(PGConnection replConn) throws SQLException {
        try {
            return createSlot(replConn);
        } catch (SQLException e) {
            // If an unused slot already exists (e.g. created by init SQL before any offset was saved),
            // drop and recreate it so PostgreSQL exports a live snapshot for our initial load.
            if (SQLSTATE_DUPLICATE_OBJECT.equals(e.getSQLState())) {
                replConn.getReplicationAPI().dropReplicationSlot(slotName);
                return createSlot(replConn);
            }
            throw e;
        }
    }

    private ReplicationSlotInfo createSlot(PGConnection replConn) throws SQLException {
        return replConn.getReplicationAPI()
                .createReplicationSlot()
                .logical()
                .withSlotName(slotName)
                .withOutputPlugin("pgoutput")
                .make();
    }

    private static List<TableId> findPublishedTables(Connection sqlConn, String publicationName) throws SQLException {
        String sql = """
                SELECT schemaname, tablename
                FROM pg_publication_tables
                WHERE pubname = ?
                ORDER BY schemaname, tablename
                """;
        List<TableId> tables = new ArrayList<>();
        try (PreparedStatement ps = sqlConn.prepareStatement(sql)) {
            ps.setString(1, publicationName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String schema = rs.getString("schemaname");
                    String table = rs.getString("tablename");
                    if (HeartbeatWriter.isHeartbeatTable(table)) {
                        continue;
                    }
                    tables.add(new TableId(schema, table));
                }
            }
        }
        return tables;
    }

    private static int snapshotTable(
            Connection sqlConn,
            TableId table,
            Consumer<ChangeEvent> eventConsumer
    ) throws SQLException {
        String sql = "SELECT * FROM " + quoteIdentifier(table.schema()) + "." + quoteIdentifier(table.table());
        int rows = 0;

        try (Statement stmt = sqlConn.createStatement()) {
            stmt.setFetchSize(500);
            try (ResultSet rs = stmt.executeQuery(sql)) {
                ResultSetMetaData meta = rs.getMetaData();
                int columnCount = meta.getColumnCount();

                while (rs.next()) {
                    Map<String, Object> after = ChangeEvent.orderedMap();
                    for (int i = 1; i <= columnCount; i++) {
                        after.put(meta.getColumnName(i), rs.getString(i));
                    }
                    ChangeEvent event = new ChangeEvent(
                            ChangeEvent.Operation.READ,
                            table.schema(),
                            table.table(),
                            0,
                            null,
                            Collections.unmodifiableMap(after)
                    );
                    eventConsumer.accept(event);
                    rows++;
                }
            }
        }
        return rows;
    }

    static void validateSnapshotName(String snapshotName) {
        if (snapshotName == null || !VALID_SNAPSHOT_ID.matcher(snapshotName).matches()) {
            throw new IllegalArgumentException("Invalid PostgreSQL snapshot identifier: " + snapshotName);
        }
    }

    static String quoteIdentifier(String identifier) {
        Objects.requireNonNull(identifier, "identifier must not be null");
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    private record TableId(String schema, String table) {
    }
}
