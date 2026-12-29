// SQL lease-based distributed leader election lock (`@spec.LeaderLock`).

///|
/// DDL for the distributed Beat leader lock table.
pub fn lock_ddl(dialect : @moondb.Dialect, table : String) -> String {
  let key = key_text(dialect)
  "CREATE TABLE IF NOT EXISTS " +
  table +
  " (name " +
  key +
  " PRIMARY KEY, owner " +
  key +
  " NOT NULL, expires_at BIGINT NOT NULL)"
}

///|
/// SQL-backed `@spec.LeaderLock` for multi-replica Beat deployments.
pub struct SqlLock {
  driver : &@moondb.AsyncDriver
  dialect : @moondb.Dialect
  clock : () -> Int64
  table : String
}

///|
/// Create a SQL leader lock on `driver` with explicit `clock`.
pub fn SqlLock::new(
  driver : &@moondb.AsyncDriver,
  clock~ : () -> Int64,
  table~ : String = "moontask_lock",
) -> SqlLock {
  { driver, dialect: driver.dialect(), clock, table, }
}

///|
/// Ensure the lock table exists.
pub async fn SqlLock::ensure(self : SqlLock) -> Unit raise @spec.Refused {
  let _ = self.driver.execute(lock_ddl(self.dialect, self.table), []) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
pub impl @spec.LeaderLock for SqlLock with fn acquire(
  self : SqlLock,
  name : String,
  owner : String,
  ttl_ms : Int64,
) -> Bool raise @spec.Refused {
  let now = (self.clock)()
  let sel = "SELECT owner, expires_at FROM " +
    self.table +
    " WHERE name = " +
    self.dialect.placeholder(1)
  let rows = self.driver.query(sel, [@moondb.Value::Text(name)]) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
  match rows {
    [row, ..] => {
      let cur_owner = cell_text(row, 0)
      let expires_at = cell_int64(row, 1)
      if cur_owner != owner && now < expires_at {
        return false
      }
      let upd = "UPDATE " +
        self.table +
        " SET owner = " +
        self.dialect.placeholder(1) +
        ", expires_at = " +
        self.dialect.placeholder(2) +
        " WHERE name = " +
        self.dialect.placeholder(3)
      let _ = self.driver.execute(upd, [
        @moondb.Value::Text(owner),
        @moondb.Value::Int64(now + ttl_ms),
        @moondb.Value::Text(name),
      ]) catch {
        error => raise @spec.Refused::Transport(got=error.to_string())
      }
      true
    }
    [] => {
      let ins = "INSERT INTO " +
        self.table +
        " (name, owner, expires_at) VALUES (" +
        placeholders(self.dialect, 1, 3) +
        ")"
      let _ = self.driver.execute(ins, [
        @moondb.Value::Text(name),
        @moondb.Value::Text(owner),
        @moondb.Value::Int64(now + ttl_ms),
      ]) catch {
        error => raise @spec.Refused::Transport(got=error.to_string())
      }
      true
    }
  }
}

///|
pub impl @spec.LeaderLock for SqlLock with fn renew(
  self : SqlLock,
  name : String,
  owner : String,
  ttl_ms : Int64,
) -> Bool raise @spec.Refused {
  let now = (self.clock)()
  let upd = "UPDATE " +
    self.table +
    " SET expires_at = " +
    self.dialect.placeholder(1) +
    " WHERE name = " +
    self.dialect.placeholder(2) +
    " AND owner = " +
    self.dialect.placeholder(3)
  let res = self.driver.execute(upd, [
    @moondb.Value::Int64(now + ttl_ms),
    @moondb.Value::Text(name),
    @moondb.Value::Text(owner),
  ]) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
  res.rows_affected > 0L
}

///|
pub impl @spec.LeaderLock for SqlLock with fn release(
  self : SqlLock,
  name : String,
  owner : String,
) -> Unit raise @spec.Refused {
  let del = "DELETE FROM " +
    self.table +
    " WHERE name = " +
    self.dialect.placeholder(1) +
    " AND owner = " +
    self.dialect.placeholder(2)
  let _ = self.driver.execute(del, [
    @moondb.Value::Text(name),
    @moondb.Value::Text(owner),
  ]) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
pub extend SqlLock with @spec.LeaderLock::{acquire, renew, release}
