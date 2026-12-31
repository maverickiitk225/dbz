-- Sample table used by the CDC demo.
CREATE TABLE users (
    id    SERIAL PRIMARY KEY,
    name  TEXT NOT NULL,
    email TEXT NOT NULL
);

-- FULL replica identity makes UPDATE/DELETE emit the entire previous row,
-- which is useful while learning before/after change events.
ALTER TABLE users REPLICA IDENTITY FULL;

-- A publication is the set of tables whose changes pgoutput will decode.
CREATE PUBLICATION cdc_pub FOR TABLE users;

-- A logical slot remembers how far this consumer has confirmed WAL
-- and prevents PostgreSQL from recycling WAL the consumer still needs.
SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');
