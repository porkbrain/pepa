CREATE TABLE service (
    id INTEGER PRIMARY KEY CHECK (id = 0),
    epoch INTEGER NOT NULL,
    log_head INTEGER NOT NULL,
    fact_head INTEGER NOT NULL,
    app_schema INTEGER NOT NULL
);
INSERT INTO service (id, epoch, log_head, fact_head, app_schema) VALUES (0, 0, 0, 0, 0);

-- An outside change has no caller or client key, so it stores caller 0 and its
-- sequence number as the key, which no client's version 7 key equals, so one
-- unique index covers both.
CREATE TABLE command_log (
    seq INTEGER PRIMARY KEY,
    applied_at INTEGER NOT NULL,
    caller_id INTEGER NOT NULL,
    idempotency_key BLOB NOT NULL,
    change_seq INTEGER,
    command BLOB NOT NULL,
    result BLOB NOT NULL,
    UNIQUE (caller_id, idempotency_key)
);

CREATE TABLE snapshots (
    seq INTEGER PRIMARY KEY,
    data BLOB NOT NULL,
    taken_at INTEGER NOT NULL
);

CREATE TABLE facts (
    number INTEGER PRIMARY KEY,
    seq INTEGER NOT NULL,
    caller_id INTEGER NOT NULL,
    data BLOB NOT NULL
);

CREATE TABLE inboxes (
    name TEXT PRIMARY KEY,
    facts_folded INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
