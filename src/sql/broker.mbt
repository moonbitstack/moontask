// Pure SQL job queue broker using `FOR UPDATE SKIP LOCKED` on Postgres/MySQL
// and immediate transactions on SQLite.

///|
/// DDL for the SQL queue table.
pub fn queue_ddl(dialect : @moondb.Dialect, table : String) -> String {
  let key = key_text(dialect)
  let text = long_text(dialect)
  let pri = match dialect {
    @moondb.Dialect::Mysql => "INT"
    _ => "INTEGER"
  }
  "CREATE TABLE IF NOT EXISTS " +
  table +
  " (id " +
  key +
  " PRIMARY KEY, queue " +
  key +
  " NOT NULL, payload " +
  text +
  " NOT NULL, priority " +
  pri +
  " NOT NULL, status " +
  key +
  " NOT NULL, eta BIGINT NOT NULL, updated_at BIGINT NOT NULL)"
}

///|
/// Dialect-aware dequeue query using `FOR UPDATE SKIP LOCKED` where supported.
pub fn queue_claim_sql(dialect : @moondb.Dialect, table : String) -> String {
  let base = "SELECT id, queue, payload FROM " +
    table +
    " WHERE status = 'READY' AND queue = " +
    dialect.placeholder(1) +
    " AND eta <= " +
    dialect.placeholder(2) +
    " ORDER BY priority DESC, eta ASC LIMIT 1"
  match dialect {
    @moondb.Dialect::Postgres | @moondb.Dialect::Mysql =>
      base + " FOR UPDATE SKIP LOCKED"
    _ => base
  }
}

///|
/// Pure SQL `@spec.Broker` implementation with zero Redis dependency.
pub struct SqlBroker {
  driver : &@moondb.AsyncDriver
  dialect : @moondb.Dialect
  clock : () -> Int64
  table : String
}

///|
/// Create a SQL broker on `driver` with explicit `clock`.
pub fn SqlBroker::new(
  driver : &@moondb.AsyncDriver,
  clock~ : () -> Int64,
  table~ : String = "moontask_queue",
) -> SqlBroker {
  { driver, dialect: driver.dialect(), clock, table, }
}

///|
/// Create a SQL broker over a synchronous driver (such as SQLite).
pub fn SqlBroker::inline(
  driver : &@moondb.Driver,
  clock~ : () -> Int64,
  table~ : String = "moontask_queue",
) -> SqlBroker {
  SqlBroker::new(Inline::new(driver), clock~, table~)
}

///|
/// Ensure the queue table exists.
pub async fn SqlBroker::ensure(self : SqlBroker) -> Unit raise @spec.Refused {
  let _ = self.driver.execute(queue_ddl(self.dialect, self.table), []) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
pub impl @spec.Broker for SqlBroker with fn publish(
  self : SqlBroker,
  queue : String,
  message : @spec.Message,
) -> Unit raise @spec.Refused {
  let now = (self.clock)()
  let eta = message.eta.unwrap_or(now)
  let sql = "INSERT INTO " +
    self.table +
    " (id, queue, payload, priority, status, eta, updated_at) VALUES (" +
    placeholders(self.dialect, 1, 7) +
    ")"
  let params = [
    @moondb.Value::Text(message.id),
    @moondb.Value::Text(queue),
    @moondb.Value::Text(message.text()),
    @moondb.Value::Int(message.priority),
    @moondb.Value::Text("READY"),
    @moondb.Value::Int64(eta),
    @moondb.Value::Int64(now),
  ]
  let _ = self.driver.execute(sql, params) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
pub impl @spec.Broker for SqlBroker with fn consume(
  self : SqlBroker,
  queues : ArrayView[String],
  prefetch~ : Int32,
) -> @spec.Delivery raise @spec.Refused {
  ignore(prefetch)
  let now = (self.clock)()
  for queue in queues {
    let rows = self.driver.query(queue_claim_sql(self.dialect, self.table), [
      @moondb.Value::Text(queue),
      @moondb.Value::Int64(now),
    ]) catch {
      error => raise @spec.Refused::Transport(got=error.to_string())
    }
    match rows {
      [row, ..] => {
        let id = cell_text(row, 0)
        let q = cell_text(row, 1)
        let payload = cell_text(row, 2)
        let update = "UPDATE " +
          self.table +
          " SET status = 'LOCKED', updated_at = " +
          self.dialect.placeholder(1) +
          " WHERE id = " +
          self.dialect.placeholder(2)
        let _ = self.driver.execute(update, [
          @moondb.Value::Int64(now),
          @moondb.Value::Text(id),
        ]) catch {
          error => raise @spec.Refused::Transport(got=error.to_string())
        }
        return {
          message: @spec.Message::parse(payload),
          queue: q,
          receipt: id,
        }
      }
      [] => ()
    }
  }
  raise @spec.Refused::Missing(kind="queue")
}

///|
pub impl @spec.Broker for SqlBroker with fn ack(
  self : SqlBroker,
  delivery : @spec.Delivery,
) -> Unit raise @spec.Refused {
  let sql = "DELETE FROM " +
    self.table +
    " WHERE id = " +
    self.dialect.placeholder(1)
  let _ = self.driver.execute(sql, [@moondb.Value::Text(delivery.receipt)]) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
pub impl @spec.Broker for SqlBroker with fn reject(
  self : SqlBroker,
  delivery : @spec.Delivery,
  requeue~ : Bool,
) -> Unit raise @spec.Refused {
  let status = if requeue { "READY" } else { "DEAD" }
  let sql = "UPDATE " +
    self.table +
    " SET status = " +
    self.dialect.placeholder(1) +
    ", updated_at = " +
    self.dialect.placeholder(2) +
    " WHERE id = " +
    self.dialect.placeholder(3)
  let _ = self.driver.execute(sql, [
    @moondb.Value::Text(status),
    @moondb.Value::Int64((self.clock)()),
    @moondb.Value::Text(delivery.receipt),
  ]) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
pub extend SqlBroker with @spec.Broker::{publish, consume, ack, reject}
