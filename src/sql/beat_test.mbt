// Persistent BeatStore tests across dialects and restart recovery.

///|
struct MemoryBeatDriver {
  dialect : @moondb.Dialect
  issued : Array[(String, Array[@moondb.Value])]
  table : Map[String, (Int64, Int64)]
}

///|
fn MemoryBeatDriver::new(dialect : @moondb.Dialect) -> MemoryBeatDriver {
  { dialect, issued: [], table: Map([]), }
}

///|
pub impl @moondb.Driver for MemoryBeatDriver with fn execute(self, sql, params) -> @moondb.ExecResult raise {
  self.issued.push((sql, params))
  if sql.contains("INSERT INTO") && params.length() == 3 {
    match (params[0], params[1], params[2]) {
      (
        @moondb.Value::Text(name),
        @moondb.Value::Int64(last_run),
        @moondb.Value::Int64(total),
      ) => self.table[name] = (last_run, total)
      _ => ()
    }
  }
  { rows_affected: 1L, last_insert_id: 0L, }
}

///|
pub impl @moondb.Driver for MemoryBeatDriver with fn query(self, sql, params) -> Array[
  @moondb.Row,
] raise {
  self.issued.push((sql, params))
  if params.length() == 1 {
    match params[0] {
      @moondb.Value::Text(name) =>
        match self.table.get(name) {
          Some((last_run, total)) =>
            [
              {
                columns: ["name", "last_run_ms", "total_runs"],
                values: [
                  @moondb.Value::Text(name),
                  @moondb.Value::Int64(last_run),
                  @moondb.Value::Int64(total),
                ],
              },
            ]
          None => []
        }
      _ => []
    }
  } else {
    []
  }
}

///|
pub impl @moondb.Driver for MemoryBeatDriver with fn begin(_self) -> Unit raise {

}

///|
pub impl @moondb.Driver for MemoryBeatDriver with fn commit(_self) -> Unit raise {

}

///|
pub impl @moondb.Driver for MemoryBeatDriver with fn rollback(_self) -> Unit raise {

}

///|
pub impl @moondb.Driver for MemoryBeatDriver with fn close(_self) -> Unit {

}

///|
pub impl @moondb.Driver for MemoryBeatDriver with fn dialect(self) -> @moondb.Dialect {
  self.dialect
}

///|
async test "beat store: ensure and dialect-aware upsert SQL across SQLite, Postgres, MySQL" {
  let sqlite_drv = MemoryBeatDriver::new(@moondb.Dialect::Sqlite)
  let sqlite_store = @sql.BeatStore::inline(sqlite_drv)
  assert_eq(sqlite_store.dialect(), @moondb.Dialect::Sqlite)
  assert_eq(sqlite_store.table(), "moontask_beat")
  sqlite_store.ensure()
  assert_true(
    sqlite_drv.issued[0].0.contains("CREATE TABLE IF NOT EXISTS moontask_beat"),
  )
  sqlite_store.save({ name: "hourly", last_run_ms: 1000L, total_runs: 1L, })
  assert_true(sqlite_drv.issued[1].0.contains("ON CONFLICT (name) DO UPDATE"))

  let pg_drv = MemoryBeatDriver::new(@moondb.Dialect::Postgres)
  let pg_store = @sql.BeatStore::inline(pg_drv, table="custom_beat")
  assert_eq(pg_store.table(), "custom_beat")
  pg_store.save({ name: "hourly", last_run_ms: 2000L, total_runs: 2L, })
  assert_true(pg_drv.issued[0].0.contains("VALUES ($1, $2, $3)"))
  assert_true(pg_drv.issued[0].0.contains("excluded.last_run_ms"))

  let mysql_drv = MemoryBeatDriver::new(@moondb.Dialect::Mysql)
  let mysql_store = @sql.BeatStore::inline(mysql_drv)
  mysql_store.ensure()
  assert_true(mysql_drv.issued[0].0.contains("VARCHAR(191)"))
  mysql_store.save({ name: "hourly", last_run_ms: 3000L, total_runs: 3L, })
  assert_true(mysql_drv.issued[1].0.contains("ON DUPLICATE KEY UPDATE"))
  assert_true(mysql_drv.issued[1].0.contains("VALUES (?, ?, ?)"))
}

///|
async test "beat store: due_entries persists cursors and prevents duplicate fire across restart" {
  let drv = MemoryBeatDriver::new(@moondb.Dialect::Sqlite)
  let store1 = @sql.BeatStore::inline(drv)
  store1.ensure()
  assert_eq(store1.load("cleanup"), None)

  // First tick: both entries never ran, both fire.
  let first = store1.due_entries(
    [("cleanup", 60000L), ("report", 300000L)],
    100000L,
  )
  assert_eq(first.length(), 2)
  assert_eq(first[0], { name: "cleanup", last_run_ms: 100000L, total_runs: 1L, })
  assert_eq(first[1], { name: "report", last_run_ms: 100000L, total_runs: 1L, })

  // Simulated restart: fresh BeatStore over same backing database at +30s fires neither.
  let store2 = @sql.BeatStore::inline(drv)
  let too_early = store2.due_entries(
    [("cleanup", 60000L), ("report", 300000L)],
    130000L,
  )
  assert_eq(too_early.length(), 0)

  // At +60s exactly, only cleanup is due and total_runs increments to 2.
  let second = store2.due_entries(
    [("cleanup", 60000L), ("report", 300000L)],
    160000L,
  )
  assert_eq(second.length(), 1)
  assert_eq(second[0], {
    name: "cleanup",
    last_run_ms: 160000L,
    total_runs: 2L,
  })
  assert_eq(store2.load("cleanup"), Some(second[0]))
}
