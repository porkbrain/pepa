CREATE TABLE additions (
    fact INTEGER PRIMARY KEY,
    caller_id INTEGER NOT NULL,
    delta INTEGER NOT NULL
) STRICT;

CREATE INDEX additions_by_caller ON additions (caller_id, fact);
