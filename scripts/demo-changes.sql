-- Run these after the CDC engine is streaming.
INSERT INTO users (name, email) VALUES ('Alice', 'alice@example.com');
INSERT INTO users (name, email) VALUES ('Bob', 'bob@example.com');

BEGIN;
UPDATE users SET name = 'Alicia' WHERE name = 'Alice';
UPDATE users SET email = 'alicia@example.com' WHERE name = 'Alicia';
COMMIT;

DELETE FROM users WHERE name = 'Bob';
