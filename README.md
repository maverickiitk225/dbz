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

All 7 phases are implemented end-to-end: PostgreSQL logical replication setup, streaming `pgJDBC` replication client, binary `pgoutput` decoder, `ChangeEvent` mapping, transaction buffering, local atomic offset persistence, LSN acknowledgement, and consistent initial snapshot with seamless WAL handoff.

## Architecture

```text
First run (no local offset):
  Snapshotter (CREATE_REPLICATION_SLOT -> exported MVCC snapshot -> READ events -> save consistentPoint)
      |
      v  (zero-gap, zero-duplicate handoff at consistentPoint)
PostgreSQL WAL
    |
    v
Logical Decoding (pgoutput, proto_version=1) -> Replication Slot (cdc_slot)
    |
    v
ReplicationClient (pgJDBC CopyBoth stream; resumes from saved LSN)
    |
    v
PgOutputDecoder (binary ByteBuffer decoder + relation cache)
    |
    v
TransactionProcessor (buffers Begin..Commit in WAL order via ChangeEventMapper)
    |
    v
CommittedTransaction Consumer (prints transaction + ChangeEvent JSON)
    |
    v
OffsetStore (atomic data/cdc_slot.lsn) + LSN Ack (confirmed_flush_lsn)
```

## Learning Roadmap

This project was built incrementally, one phase at a time:

### [x] Phase 1: PostgreSQL Setup
- Run PostgreSQL 16 via Docker Compose (`docker-compose.yml`) with `wal_level=logical`, `max_replication_slots=4`, and `max_wal_senders=4`.
- Initialize a sample `users` table (`id`, `name`, `email`) with `REPLICA IDENTITY FULL`, publication `cdc_pub`, and logical replication slot `cdc_slot` using the `pgoutput` plugin (`docker/init/01-init.sql`).
- **Concepts:** Why WAL exists, physical vs. logical replication, publications, replication slots and WAL retention, and what `pgoutput` does internally.

### [x] Phase 2: Logical Replication Client (`ReplicationClient`)
- Connect using PostgreSQL JDBC's replication API (`assumeMinServerVersion=9.4`, `replication=database`, `preferQueryMode=simple`).
- Attach to `cdc_slot` (`proto_version=1`, `publication_names=cdc_pub`), poll `readPending()` in a loop, handle graceful shutdown via a JVM shutdown hook + `CountDownLatch`, and optionally dump raw hex/ASCII payloads + decoded messages with `--raw`.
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
- Covered by unit tests in `ChangeEventMapperTest`.
- **Concepts:** When PostgreSQL sends previous row values, how `REPLICA IDENTITY` (`DEFAULT`, `FULL`, `NOTHING`, `INDEX`) affects `before`, and why unavailable / unchanged TOAST values must not be collapsed into SQL `NULL`.

### [x] Phase 5: Transaction Handling (`TransactionProcessor` & `CommittedTransaction`)
- Buffers mapped `ChangeEvent`s between `Begin` and `Commit` in WAL order (non-streaming `proto_version=1`, where PostgreSQL's `ReorderBuffer` guarantees non-overlapping transactions on the wire).
- Delivers each `CommittedTransaction` (`transactionId`, `commitLsn`, `endLsn`, immutable list of events) atomically to the consumer upon `Commit`, resetting internal state before invoking the consumer.
- Validates transaction boundaries (rejects nested `Begin`, `Commit` without `Begin`, and DML outside an active transaction).
- Covered by unit tests in `TransactionProcessorTest`.

### [x] Phase 6: Offset Store & LSN Acknowledgement (`OffsetStore` & `Lsn`)
- Persists the last committed transaction's `endLsn` locally in PostgreSQL hex format (`data/cdc_slot.lsn`) using atomic write-to-`.tmp` then rename (`ATOMIC_MOVE` with fallback) so crashes mid-write cannot corrupt the offset file.
- On startup, `ReplicationClient` loads the saved LSN and passes it to `withStartPosition(...)` to resume cleanly without re-delivering committed transactions.
- Follows the at-least-once delivery sequence per committed transaction:
  1. Deliver the `CommittedTransaction` to the consumer.
  2. Persist `endLsn` locally via `OffsetStore.save(...)`.
  3. Acknowledge `endLsn` back to PostgreSQL (`setAppliedLSN`, `setFlushedLSN`, `forceUpdateStatus`) so `confirmed_flush_lsn` advances and old WAL segments can be recycled.
- Covered by unit tests in `OffsetStoreTest`.

### [x] Phase 7: Initial Snapshot & Seamless WAL Handoff (`Snapshotter`)
- On first startup (when no `data/cdc_slot.lsn` exists), creates a fresh logical slot so PostgreSQL exports a consistent MVCC snapshot (`snapshotName`) frozen at `consistentPoint`.
- Keeps the replication connection open and idle while a separate `REPEATABLE READ READ ONLY` SQL connection runs `SET TRANSACTION SNAPSHOT '<snapshotName>'`, discovers all tables in `pg_publication_tables`, and emits existing rows as `ChangeEvent(Operation.READ)`.
- Saves `consistentPoint` to `OffsetStore` only after the snapshot finishes cleanly (at-least-once) and starts WAL streaming from `consistentPoint` with zero gaps and zero duplicates.
- Covered by unit + live concurrent-write integration tests in `SnapshotterTest`, and full WAL + LSN ack + restart tests in `EndToEndCdcTest`.

## Repository Structure

```text
.
├── .cursor/rules/                      # Step-by-step teaching workflow & Java CDC rules
├── docker-compose.yml                  # PostgreSQL 16 configured for logical replication
├── docker/init/01-init.sql             # Sample users table, publication, and pgoutput slot
├── pom.xml                             # Maven project (Java 21, PostgreSQL JDBC, JUnit 5)
├── scripts/
│   ├── demo-changes.sql                # Sample INSERT / UPDATE / DELETE SQL statements
│   └── run-demo.sh                     # Helper script to start Postgres, build, and run
└── src/
    ├── main/java/cdc/
    │   ├── ReplicationClient.java      # End-to-end pgJDBC replication client (Phases 2–7)
    │   ├── Snapshotter.java            # Phase 7: exported MVCC snapshot + WAL handoff
    │   ├── PgOutputDecoder.java        # Phase 3: binary ByteBuffer pgoutput v1 decoder
    │   ├── ChangeEventMapper.java      # Phase 4: DML + RelationMetadata -> ChangeEvent
    │   ├── TransactionProcessor.java   # Phase 5: Begin..Commit buffering in WAL order
    │   ├── OffsetStore.java            # Phase 6: atomic local LSN file persistence (data/*.lsn)
    │   ├── ChangeEvent.java            # Structured row-level event with JSON formatting
    │   ├── PgOutputMessage.java        # Sealed hierarchy for decoded pgoutput messages
    │   ├── RelationMetadata.java       # Table & column metadata from R messages
    │   ├── ColumnValue.java            # TEXT / NULL / UNCHANGED_TOAST / UNAVAILABLE
    │   ├── CommittedTransaction.java   # Ordered change events for one committed tx
    │   └── Lsn.java                    # 64-bit LSN formatting & parsing (high32/low32)
    └── test/java/cdc/
        ├── PgOutputDecoderTest.java    # Binary pgoutput decoding unit tests
        ├── ChangeEventMapperTest.java  # ChangeEvent mapping & replica identity unit tests
        ├── TransactionProcessorTest.java # Transaction buffering & boundary unit tests
        ├── OffsetStoreTest.java        # Atomic offset persistence unit tests
        ├── SnapshotterTest.java        # Exported snapshot + concurrent-write handoff tests
        └── EndToEndCdcTest.java        # Live WAL streaming, LSN ack, and restart replay test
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

Run unit & live integration tests:

```bash
mvn test
```

Start the replication client (runs initial snapshot on first start, streams committed transactions as JSON, saves `data/cdc_slot.lsn`, and acknowledges LSNs):

```bash
./scripts/run-demo.sh
# or directly via Maven:
mvn compile exec:java
```

Optional CLI flags (`--raw` dumps raw hex/ASCII + decoded `PgOutputMessage`; `--no-snapshot` skips the first-run snapshot):

```bash
mvn compile exec:java -Dexec.args="--raw"
mvn compile exec:java -Dexec.args="--no-snapshot"
```

Apply sample DML changes in another terminal while the client is running:

```bash
docker exec -i pg-cdc psql -U cdc -d cdc < scripts/demo-changes.sql
```

Inspect the persisted local offset and PostgreSQL's confirmed flush LSN after changes are processed:

```bash
cat data/cdc_slot.lsn
docker exec -it pg-cdc psql -U cdc -d cdc -c "SELECT slot_name, active, restart_lsn, confirmed_flush_lsn FROM pg_replication_slots;"
```

Reset PostgreSQL state and local offset (including slot and volume):

```bash
docker compose down -v && rm -f data/cdc_slot.lsn
```
