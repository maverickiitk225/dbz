package cdc;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodically upserts a single row in an internal heartbeat table ({@code cdc_heartbeat})
 * that belongs to the publication.
 *
 * <p>When published tables are quiet while unpublished tables (or other databases on the
 * same PostgreSQL server) generate heavy WAL, periodic heartbeats emit a tiny committed
 * transaction at the tip of the WAL so local {@link OffsetStore}, {@code confirmed_flush_lsn},
 * and {@code restart_lsn} all advance and PostgreSQL can safely recycle old WAL segments.
 */
public class HeartbeatWriter implements AutoCloseable {

    public static final String DEFAULT_TABLE = "cdc_heartbeat";

    private final String jdbcUrl;
    private final String user;
    private final String password;
    private final String publicationName;
    private final String tableName;
    private final Duration interval;

    private ScheduledExecutorService scheduler;

    public HeartbeatWriter(
            String jdbcUrl,
            String user,
            String password,
            String publicationName,
            Duration interval
    ) {
        this(jdbcUrl, user, password, publicationName, DEFAULT_TABLE, interval);
    }

    public HeartbeatWriter(
            String jdbcUrl,
            String user,
            String password,
            String publicationName,
            String tableName,
            Duration interval
    ) {
        this.jdbcUrl = Objects.requireNonNull(jdbcUrl, "jdbcUrl must not be null");
        this.user = Objects.requireNonNull(user, "user must not be null");
        this.password = Objects.requireNonNull(password, "password must not be null");
        this.publicationName = Objects.requireNonNull(publicationName, "publicationName must not be null");
        this.tableName = Objects.requireNonNull(tableName, "tableName must not be null");
        this.interval = Objects.requireNonNull(interval, "interval must not be null");
        if (interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("interval must be positive: " + interval);
        }
    }

    public void ensureHeartbeatTable() throws SQLException {
        String quotedTable = Snapshotter.quoteIdentifier(tableName);
        String quotedPub = Snapshotter.quoteIdentifier(publicationName);

        try (Connection conn = DriverManager.getConnection(jdbcUrl, user, password);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE IF NOT EXISTS " + quotedTable + " ("
                    + "id INT PRIMARY KEY, "
                    + "last_heartbeat TIMESTAMPTZ NOT NULL"
                    + ")");

            if (!isTableInPublication(conn, publicationName, tableName)) {
                stmt.execute("ALTER PUBLICATION " + quotedPub + " ADD TABLE " + quotedTable);
            }
        }
    }

    public void sendHeartbeat() throws SQLException {
        String quotedTable = Snapshotter.quoteIdentifier(tableName);
        String sql = "INSERT INTO " + quotedTable + " (id, last_heartbeat) VALUES (1, now()) "
                + "ON CONFLICT (id) DO UPDATE SET last_heartbeat = EXCLUDED.last_heartbeat";

        try (Connection conn = DriverManager.getConnection(jdbcUrl, user, password);
             Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
        }
    }

    public void start() {
        if (scheduler != null) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "cdc-heartbeat");
            t.setDaemon(true);
            return t;
        });
        long periodMs = interval.toMillis();
        scheduler.scheduleWithFixedDelay(this::sendHeartbeatSafely, periodMs, periodMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }

    public static boolean isHeartbeatEvent(ChangeEvent event) {
        return event != null && isHeartbeatTable(event.table());
    }

    public static boolean isHeartbeatTable(String tableName) {
        return DEFAULT_TABLE.equals(tableName);
    }

    private void sendHeartbeatSafely() {
        try {
            sendHeartbeat();
        } catch (SQLException e) {
            System.err.println("[Heartbeat] failed to write heartbeat: " + e.getMessage());
        }
    }

    private static boolean isTableInPublication(
            Connection conn,
            String publicationName,
            String tableName
    ) throws SQLException {
        String sql = """
                SELECT 1
                FROM pg_publication_tables
                WHERE pubname = ? AND tablename = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, publicationName);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }
}
