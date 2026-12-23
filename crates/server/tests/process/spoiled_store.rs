//! Changes to a `Counter` service's store that no service makes.

use std::path::Path;
use std::time::Duration;

use pepa_store::rusqlite::{Connection, Params};

/// For what no [`pepa_store::Store`] writes, also while a service has the store open.
pub(crate) fn open_sqlite(path: &Path) -> Result<Connection, String> {
    let conn = Connection::open(path).map_err(|e| e.to_string())?;
    conn.busy_timeout(Duration::from_secs(5))
        .map_err(|e| e.to_string())?;
    Ok(conn)
}

/// Executes `sql`, which must change one row.
pub(crate) fn change_one_row(store: &Path, sql: &str, values: impl Params) -> Result<(), String> {
    let changed = open_sqlite(store)?
        .execute(sql, values)
        .map_err(|e| format!("{sql}: {e}"))?;
    if changed != 1 {
        return Err(format!("{sql} changed {changed} rows, not 1"));
    }
    Ok(())
}

pub(crate) fn overwrite_first_snapshot(store: &Path, data: &[u8]) -> Result<(), String> {
    change_one_row(
        store,
        "UPDATE snapshots SET data = ?1 WHERE seq = 0",
        [data],
    )
}
