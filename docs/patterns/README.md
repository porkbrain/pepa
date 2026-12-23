# Patterns

One short file per recurring problem when building a service on `pepa`.

- **History that grows forever:** facts and an inbox ([facts-and-inbox.md](facts-and-inbox.md)).
- **Short-lived state shared by a few:** a room ([room.md](room.md)).
- **Live state per caller:** a push that keeps only the latest ([latest-only-push.md](latest-only-push.md)).
- **Something due later:** the app's next due moment ([next-due-moment.md](next-due-moment.md)).
- **Calling an outside service:** the result comes back as a logged change ([outside-service.md](outside-service.md)).
- **Records to look up and join:** a SQL service ([sql-service.md](sql-service.md)).

## Format and check

Each pattern file has five sections: `## Problem`, `## How to recognise it`, `## Pick`, `## Rejected` and `## Example`.
Code paths are written in backticks relative to the repository root (`crates/server/src/pushes.rs`).
Tests are written in backticks as `path::test_fn`.
`just patterns-check` fails when a pattern file is missing from this index, drops a required section, or names a path or test that no longer exists.
