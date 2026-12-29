// Persistent Beat schedule cursor over moondb so periodic schedules survive
// restarts without duplicate firing.

///|
/// Last execution state of one named periodic Beat schedule entry.
#derive(Eq, Debug)
pub(all) struct BeatEntryState {
  name : String
  last_run_ms : Int64
  total_runs : Int64
}

///|
pub extend BeatEntryState with Eq::{equal, not_equal}

///|
pub extend BeatEntryState with Debug::{to_repr}

///|
/// Persistent Beat schedule store backed by any `@moondb.AsyncDriver`.
pub struct BeatStore {
  driver : &@moondb.AsyncDriver
  dialect : @moondb.Dialect
  table : String
}

///|
/// Create a persistent Beat schedule store over an asynchronous driver.
pub fn BeatStore::new(
  driver : &@moondb.AsyncDriver,
  table~ : String = "moontask_beat",
) -> BeatStore {
  { driver, dialect: driver.dialect(), table, }
}

///|
/// Create a persistent Beat schedule store over a synchronous driver (such as SQLite).
pub fn BeatStore::inline(
  driver : &@moondb.Driver,
  table~ : String = "moontask_beat",
) -> BeatStore {
  BeatStore::new(Inline::new(driver), table~)
}

///|
/// Dialect spoken by the backing driver.
pub fn BeatStore::dialect(self : BeatStore) -> @moondb.Dialect {
  self.dialect
}

///|
/// Table name holding persisted Beat schedule cursors.
pub fn BeatStore::table(self : BeatStore) -> String {
  self.table
}

///|
fn beat_ddl(dialect : @moondb.Dialect, table : String) -> String {
  let key = key_text(dialect)
  "CREATE TABLE IF NOT EXISTS " +
  table +
  " (name " +
  key +
  " PRIMARY KEY, last_run_ms BIGINT NOT NULL, total_runs BIGINT NOT NULL)"
}

///|
fn beat_select(dialect : @moondb.Dialect, table : String) -> String {
  "SELECT name, last_run_ms, total_runs FROM " +
  table +
  " WHERE name = " +
  dialect.placeholder(1)
}

///|
fn beat_upsert(dialect : @moondb.Dialect, table : String) -> String {
  let columns = "(name, last_run_ms, total_runs)"
  let values = "VALUES (" + placeholders(dialect, 1, 3) + ")"
  let head = "INSERT INTO " + table + " " + columns + " " + values
  match dialect {
    @moondb.Dialect::Mysql =>
      head +
      " ON DUPLICATE KEY UPDATE last_run_ms = VALUES(last_run_ms), total_runs = VALUES(total_runs)"
    _ =>
      head +
      " ON CONFLICT (name) DO UPDATE SET last_run_ms = excluded.last_run_ms, total_runs = excluded.total_runs"
  }
}

///|
/// Create the Beat cursor table if it does not exist yet.
pub async fn BeatStore::ensure(self : BeatStore) -> Unit raise @spec.Refused {
  let _ = self.driver.execute(beat_ddl(self.dialect, self.table), []) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
/// Load the persisted cursor for schedule `name`, or `None` if never fired.
pub async fn BeatStore::load(
  self : BeatStore,
  name : String,
) -> BeatEntryState? raise @spec.Refused {
  let rows = self.driver.query(beat_select(self.dialect, self.table), [
    @moondb.Value::Text(name),
  ]) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
  match rows {
    [] => None
    [row, ..] =>
      Some({
        name: cell_text(row, 0),
        last_run_ms: cell_int64(row, 1),
        total_runs: cell_int64(row, 2),
      })
  }
}

///|
/// Persist `state` for a schedule entry using a single dialect-aware upsert.
pub async fn BeatStore::save(
  self : BeatStore,
  state : BeatEntryState,
) -> Unit raise @spec.Refused {
  let sql = beat_upsert(self.dialect, self.table)
  let params = [
    @moondb.Value::Text(state.name),
    @moondb.Value::Int64(state.last_run_ms),
    @moondb.Value::Int64(state.total_runs),
  ]
  let _ = self.driver.execute(sql, params) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
/// Evaluate `(name, interval_ms)` schedule entries against `now_ms`, persisting
/// and returning every entry that is due (`None` or `now_ms - last_run_ms >= interval_ms`).
pub async fn BeatStore::due_entries(
  self : BeatStore,
  entries : ArrayView[(String, Int64)],
  now_ms : Int64,
) -> Array[BeatEntryState] raise @spec.Refused {
  let due : Array[BeatEntryState] = []
  for entry in entries {
    let (name, interval_ms) = entry
    let current = self.load(name)
    let should_run = match current {
      None => true
      Some(prev) => now_ms - prev.last_run_ms >= interval_ms
    }
    if should_run {
      let next_runs = match current {
        None => 1L
        Some(prev) => prev.total_runs + 1L
      }
      let next : BeatEntryState = {
        name,
        last_run_ms: now_ms,
        total_runs: next_runs,
      }
      self.save(next)
      due.push(next)
    }
  }
  due
}
