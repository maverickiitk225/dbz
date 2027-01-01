CREATE TABLE users (
    id    SERIAL PRIMARY KEY,
    name  TEXT NOT NULL,
    email TEXT NOT NULL
);

-- FULL replica identity makes UPDATE/DELETE emit the entire previous row.
ALTER TABLE users REPLICA IDENTITY FULL;

-- Internal 1-row heartbeat table used to advance OffsetStore, confirmed_flush_lsn,
-- and restart_lsn when business tables are idle while unpublished tables write WAL.
CREATE TABLE cdc_heartbeat (
    id             INT PRIMARY KEY,
    last_heartbeat TIMESTAMPTZ NOT NULL
);

CREATE PUBLICATION cdc_pub FOR TABLE users, cdc_heartbeat;

-- Logical slot tracks confirmed WAL progress and retains needed WAL segments.
SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');
