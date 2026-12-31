# pg-cdc (`dbz`) — Simplified Debezium-like PostgreSQL CDC Engine

An educational Change Data Capture (CDC) engine for PostgreSQL built from scratch in Java 21 to understand how tools like the Debezium PostgreSQL connector work under the hood.

The goal is clarity, correctness, and step-by-step learning rather than building a production framework.

## Technology Stack

- **Java 21** & **Maven**
- **PostgreSQL 16** (via Docker Compose)
- **PostgreSQL JDBC Driver** (`org.postgresql:postgresql` — logical replication API only; `pgoutput` decoding is implemented by hand)
- **JUnit 5** for unit tests

> No Debezium, Kafka, Kafka Connect, or external CDC frameworks are used.

## Current Status

**Implemented:** Phases 1–4 (PostgreSQL logical replication setup, streaming replication client, binary `pgoutput` decoder, and `ChangeEvent` JSON mapping).  
**Upcoming:** Phase 5 (transaction buffering) and Phase 6 (offset store & LSN acknowledgement).

Currently active pipeline:

```text
PostgreSQL WAL
    |
    v
Logical Decoding (pgoutput, proto_version=1) -> Replication Slot (cdc_slot)
    |
    v
ReplicationClient (pgJDBC CopyBoth stream)
    |
    v
PgOutputDecoder (binary ByteBuffer decoder + relation cache)
    |
    v
ChangeEventMapper (INSERT / UPDATE / DELETE -> JSON on stdout)
```

> **Planned additions:** Transaction buffering (`BEGIN`..`COMMIT` into `CommittedTransaction` in Phase 5) and local LSN persistence / slot acknowledgement (Phase 6).

## Learning Roadmap

This project is built incrementally, one phase at a time:

### [x] Phase 1: PostgreSQL Setup
- Run PostgreSQL 16 via Docker Compose (`docker-compose.yml`) with `wal_level=logical`, `max_replication_slots=4`, and `max_wal_senders=4`.
- Initialize a sample `users` table (`id`, `name`, `email`) with `REPLICA IDENTITY FULL`, publication `cdc_pub`, and logical replication slot `cdc_slot` using the `pgoutput` plugin (`docker/init/01-init.sql`).
- **Concepts:** Why WAL exists, physical vs. logical replication, publications, replication slots and WAL retention, and what `pgoutput` does internally.

### [x] Phase 2: Logical Replication Client (`ReplicationClient`)
- Connect using PostgreSQL JDBC's replication API (`assumeMinServerVersion=9.4`, `replication=database`, `preferQueryMode=simple`).
- Attach to `cdc_slot` (`proto_version=1`, `publication_names=cdc_pub`), poll `readPending()` in a loop, handle graceful shutdown via a JVM shutdown hook + `CountDownLatch`, and optionally dump raw hex/ASCII payloads + decoded messages with `--raw`.
- Intentionally leaves `confirmed_flush_lsn` unadvanced until Phase 6 so restarting replays WAL messages during development.
- **Concepts:** Replication vs. regular SQL connections, WAL streaming protocol, and how `PGReplicationStream` exposes `ByteBuffer` slices.

### [x] Phase 3: `pgoutput` Protocol Decoder (`PgOutputDecoder`)
- Hand-written big-endian `ByteBuffer` binary decoder for `pgoutput` protocol version 1 (non-streaming):
  - `B` — Begin (`finalLsn`, `commitTimestamp`, `transactionId`)
  - `C` — Commit (`commitLsn`, `endLsn`, `commitTimestamp`)
  - `R` — Relation (cached in an in-memory `relationId -> RelationMetadata` map)
  - `I` — Insert (`'N'` new tuple)
  - `U` — Update (optional `'K'` key or `'O'` full old tuple + `'N'` new tuple)
  - `D` — Delete (`'K'` key or `'O'` full old tuple)
  - Unsupported message types are returned as `PgOutputMessage.Skipped`.
- Decodes text-format column values (`'t'`), SQL `NULL` (`'n'`), and unchanged TOAST markers (`'u'`) into `ColumnValue`.
- Covered by unit tests in `PgOutputDecoderTest` using synthetic `ByteBuffer` wire payloads.
- **Concepts:** Exact binary layout of each `pgoutput` message type and non-zero `ByteBuffer` offsets.

### [x] Phase 4: Change Event Model (`ChangeEventMapper` & `ChangeEvent`)
- Transforms decoded DML messages (`Insert`, `Update`, `Delete`) plus cached `RelationMetadata` and the active `transactionId` into structured `ChangeEvent` records printed as JSON:
  ```json
  {
    "operation": "UPDATE",
    "schema": "public",
    "table": "users",
    "transactionId": 1024,
    "before": {"id": "1", "name": "Alice", "email": "alice@example.com"},
    "after": {"id": "1", "name": "Alicia", "email": "alice@example.com"}
  }
  ```
- Preserves the semantic difference between missing and `NULL` values:
  - SQL `NULL` -> emitted as `null` in the row map.
  - Unavailable non-key columns in `'K'` (key-only) tuples -> omitted from `before` instead of being misreported as `null`.
  - Unchanged TOAST (`'u'`) -> emitted as `"__unavailable_toast__"`.
- Wired into `ReplicationClient` and covered by unit tests in `ChangeEventMapperTest`.
- **Concepts:** When PostgreSQL sends previous row values, how `REPLICA IDENTITY` (`DEFAULT`, `FULL`, `NOTHING`, `INDEX`) affects `before`, and why unavailable / unchanged TOAST values must not be collapsed into SQL `NULL`.

### [ ] Phase 5: Transaction Handling
- Buffer row change events between `BEGIN` and `COMMIT` in WAL order (non-streaming protocol, assuming transactions fit in memory).
- Deliver each `CommittedTransaction` atomically to the change event consumer upon `COMMIT`. *(Model `CommittedTransaction` is defined; buffering processor not yet implemented.)*

### [ ] Phase 6: Offset Store & LSN Acknowledgement
- Persist the last processed transaction's `endLsn` locally (`data/*.lsn`).
- Acknowledge flushed LSNs back to PostgreSQL (`setFlushedLSN`) so the replication slot can safely advance and release old WAL segments, enabling clean restarts without losing or re-delivering committed transactions. *(Helper `Lsn` is defined; offset store & LSN ack not yet implemented.)*

## Repository Structure

```text
.
├── .cursor/rules/                      # Step-by-step teaching workflow & Java CDC rules
├── docker-compose.yml                  # PostgreSQL 16 configured for logical replication
├── docker/init/01-init.sql             # Sample users table, publication, and pgoutput slot
├── pom.xml                             # Maven project (Java 21, PostgreSQL JDBC, JUnit 5)
├── scripts/
│   ├── demo-changes.sql                # Sample INSERT / UPDATE / DELETE SQL statements
│   └── run-demo.sh                     # Planned full-engine demo script (Phase 6)
└── src/
    ├── main/java/cdc/
    │   ├── ReplicationClient.java      # Phase 2: pgJDBC logical replication client (+ CLI)
    │   ├── PgOutputDecoder.java        # Phase 3: binary ByteBuffer pgoutput v1 decoder
    │   ├── ChangeEventMapper.java      # Phase 4: DML + RelationMetadata -> ChangeEvent
    │   ├── ChangeEvent.java            # Structured row-level event with JSON formatting
    │   ├── PgOutputMessage.java        # Sealed hierarchy for decoded pgoutput messages
    │   ├── RelationMetadata.java       # Table & column metadata from R messages
    │   ├── ColumnValue.java            # TEXT / NULL / UNCHANGED_TOAST / UNAVAILABLE
    │   ├── CommittedTransaction.java   # Ordered change events for one committed tx (Phase 5)
    │   └── Lsn.java                    # 64-bit LSN formatting & parsing (high32/low32)
    └── test/java/cdc/
        ├── PgOutputDecoderTest.java    # Binary pgoutput decoding unit tests
        └── ChangeEventMapperTest.java  # ChangeEvent mapping & replica identity unit tests
```

## Local Setup & Quick Commands

Start PostgreSQL with logical replication enabled:

```bash
docker compose up -d --wait
```

Verify the publication and replication slot:

```bash
docker exec -it pg-cdc psql -U cdc -d cdc -c "SELECT * FROM pg_publication;"
docker exec -it pg-cdc psql -U cdc -d cdc -c "SELECT slot_name, plugin, active, confirmed_flush_lsn FROM pg_replication_slots;"
```

Run unit tests (decoder & change event mapper):

```bash
mvn test
```

Start the replication client (streams decoded `ChangeEvent` JSON to stdout):

```bash
mvn compile exec:java -Dexec.mainClass="cdc.ReplicationClient"
```

To also inspect raw wire bytes (hex/ASCII) and decoded `PgOutputMessage` records:

```bash
mvn compile exec:java -Dexec.mainClass="cdc.ReplicationClient" -Dexec.args="--raw"
```

Apply sample DML changes in another terminal while the client is running:

```bash
docker exec -i pg-cdc psql -U cdc -d cdc < scripts/demo-changes.sql
```

> Note: Until Phase 6 adds LSN acknowledgement, `confirmed_flush_lsn` does not advance, so stopping and restarting `ReplicationClient` will replay previously emitted changes from `cdc_slot`.

Reset PostgreSQL state (including slot and volume):

```bash
docker compose down -v
```
