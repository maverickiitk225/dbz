# pg-cdc (`dbz`) — Simplified Debezium-like PostgreSQL CDC Engine

An educational Change Data Capture (CDC) engine for PostgreSQL built from scratch in Java 21 to understand how tools like the Debezium PostgreSQL connector work under the hood.

The goal is clarity, correctness, and step-by-step learning rather than building a production framework.

## Technology Stack

- **Java 21** & **Maven**
- **PostgreSQL 16** (via Docker Compose)
- **PostgreSQL JDBC Driver** (`org.postgresql:postgresql` — logical replication API only; `pgoutput` decoding is implemented by hand)
- **JUnit 5** for unit tests

> No Debezium, Kafka, Kafka Connect, or external CDC frameworks are used.

## Target Architecture

```text
PostgreSQL
    |
    | Write-Ahead Log (WAL)
    v
Logical Decoding (pgoutput)
    |
    v
Logical Replication Slot
    |
    | Replication protocol
    v
Replication Client
    |
    v
pgoutput Message Decoder
    |
    v
Transaction Processor
    |
    v
Change Event Consumer
    |
    v
Offset Store and LSN Acknowledgement
```

## Learning Roadmap

This project is built incrementally, one phase at a time:

### Phase 1: PostgreSQL Setup
- Run PostgreSQL 16 via Docker Compose with `wal_level=logical`, `max_replication_slots`, and `max_wal_senders`.
- Create a sample `users` table (`id`, `name`, `email`) with `REPLICA IDENTITY FULL`.
- Create publication `cdc_pub` and logical replication slot `cdc_slot` using the `pgoutput` plugin.
- **Concepts:** Why WAL exists, physical vs. logical replication, publications, replication slots and WAL retention, and what `pgoutput` does internally.

### Phase 2: Logical Replication Client
- Connect using PostgreSQL JDBC's replication connection (`assumeMinServerVersion`, `replication=database`).
- Attach to `cdc_slot`, start logical replication, continuously stream raw message bytes, and handle graceful shutdown.
- **Concepts:** Replication vs. regular SQL connections, WAL streaming protocol, and how the JDBC driver exposes replication messages.

### Phase 3: `pgoutput` Protocol Decoder
- Implement a binary decoder using Java `ByteBuffer` for protocol version 1 messages:
  - `B` — Begin
  - `C` — Commit
  - `R` — Relation (maintained in an in-memory `relationId -> RelationMetadata` map)
  - `I` — Insert
  - `U` — Update
  - `D` — Delete
- Decode transaction IDs, relation/table/column metadata, LSNs, text-format column values, SQL `NULL`, and unchanged TOAST markers.
- **Concepts:** Exact binary layout of each `pgoutput` message type.

### Phase 4: Change Event Model
- Transform decoded `pgoutput` DML messages into structured `ChangeEvent` records (`INSERT`, `UPDATE`, `DELETE`) with `before` and `after` maps, printed as JSON:
  ```json
  {
    "operation": "UPDATE",
    "schema": "public",
    "table": "users",
    "transactionId": 1024,
    "before": {
      "id": 1,
      "name": "Alice"
    },
    "after": {
      "id": 1,
      "name": "Bob"
    }
  }
  ```
- **Concepts:** When PostgreSQL sends previous row values, how `REPLICA IDENTITY` (`DEFAULT`, `FULL`, `NOTHING`, `INDEX`) affects `before`, and how unavailable / unchanged TOAST values differ from SQL `NULL`.

### Phase 5: Transaction Handling
- Buffer row change events between `BEGIN` and `COMMIT` in WAL order (non-streaming protocol, assuming transactions fit in memory).
- Deliver each `CommittedTransaction` atomically to the change event consumer upon `COMMIT`.

### Phase 6: Offset Store & LSN Acknowledgement
- Persist the last processed transaction's `endLsn` locally (`data/*.lsn`).
- Acknowledge flushed LSNs back to PostgreSQL so the replication slot can safely advance and release old WAL segments, enabling clean restarts without losing or re-delivering committed transactions.

## Repository Structure

```text
.
├── .cursor/rules/              # Step-by-step teaching workflow & Java CDC rules
├── docker-compose.yml          # PostgreSQL 16 configured for logical replication
├── docker/init/01-init.sql     # Sample users table, publication, and pgoutput slot
├── pom.xml                     # Maven project (Java 21, PostgreSQL JDBC, JUnit 5)
├── scripts/
│   ├── demo-changes.sql        # Sample INSERT / UPDATE / DELETE SQL statements
│   └── run-demo.sh             # Helper script to start Postgres, build, and run
└── src/main/java/cdc/
    ├── Lsn.java                # 64-bit LSN formatting & parsing (high32/low32)
    ├── ColumnValue.java        # TEXT / NULL / UNCHANGED_TOAST / UNAVAILABLE
    ├── RelationMetadata.java   # Table & column metadata from R messages
    ├── PgOutputMessage.java    # Sealed hierarchy for decoded pgoutput messages
    ├── ChangeEvent.java        # Structured row-level event with JSON formatting
    └── CommittedTransaction.java # Ordered change events for one committed tx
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

Apply sample DML changes (once the CDC engine is running):

```bash
docker exec -i pg-cdc psql -U cdc -d cdc < scripts/demo-changes.sql
```

Build and run unit tests:

```bash
mvn test
```

Reset PostgreSQL state (including slot and volume):

```bash
docker compose down -v
```
