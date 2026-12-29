// Transactional Outbox (`enqueue_tx`) and relay to any downstream `@spec.Broker`.

///|
/// DDL for the transactional outbox table across PostgreSQL, MySQL, and SQLite.
pub fn outbox_ddl(dialect : @moondb.Dialect, table : String) -> String {
  let key = key_text(dialect)
  let text = long_text(dialect)
  "CREATE TABLE IF NOT EXISTS " +
  table +
  " (id " +
  key +
  " PRIMARY KEY, queue " +
  key +
  " NOT NULL, payload " +
  text +
  " NOT NULL, status " +
  key +
  " NOT NULL, created_at BIGINT NOT NULL)"
}

///|
/// Enqueue `message` into `table` inside an existing database transaction or
/// connection so business writes and task dispatch commit or roll back atomically.
pub async fn enqueue_tx(
  driver : &@moondb.AsyncDriver,
  queue : String,
  message : @spec.Message,
  now_ms : Int64,
  table~ : String = "moontask_outbox",
) -> Unit raise @spec.Refused {
  let dialect = driver.dialect()
  let sql = "INSERT INTO " +
    table +
    " (id, queue, payload, status, created_at) VALUES (" +
    placeholders(dialect, 1, 5) +
    ")"
  let params = [
    @moondb.Value::Text(message.id),
    @moondb.Value::Text(queue),
    @moondb.Value::Text(message.text()),
    @moondb.Value::Text("PENDING"),
    @moondb.Value::Int64(now_ms),
  ]
  let _ = driver.execute(sql, params) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
/// Relays committed outbox rows into a downstream `@spec.Broker` (such as Redis).
pub struct OutboxRelay {
  driver : &@moondb.AsyncDriver
  dialect : @moondb.Dialect
  table : String
}

///|
/// Create an outbox relay backed by `driver`.
pub fn OutboxRelay::new(
  driver : &@moondb.AsyncDriver,
  table~ : String = "moontask_outbox",
) -> OutboxRelay {
  { driver, dialect: driver.dialect(), table, }
}

///|
/// Ensure the outbox table exists.
pub async fn OutboxRelay::ensure(
  self : OutboxRelay,
) -> Unit raise @spec.Refused {
  let _ = self.driver.execute(outbox_ddl(self.dialect, self.table), []) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
}

///|
/// Select pending outbox rows using dialect-appropriate locking.
pub fn outbox_select_sql(
  dialect : @moondb.Dialect,
  table : String,
  limit : Int32,
) -> String {
  let base = "SELECT id, queue, payload FROM " +
    table +
    " WHERE status = 'PENDING' ORDER BY created_at ASC LIMIT " +
    limit.to_string()
  match dialect {
    @moondb.Dialect::Postgres | @moondb.Dialect::Mysql =>
      base + " FOR UPDATE SKIP LOCKED"
    _ => base
  }
}

///|
/// Flush up to `limit` pending outbox rows to `broker`, marking each `SENT`.
pub async fn OutboxRelay::flush(
  self : OutboxRelay,
  broker : &@spec.Broker,
  limit~ : Int32 = 64,
) -> Int32 raise @spec.Refused {
  let rows = self.driver.query(
    outbox_select_sql(self.dialect, self.table, limit),
    [],
  ) catch {
    error => raise @spec.Refused::Transport(got=error.to_string())
  }
  let mut sent = 0
  for row in rows {
    let id = cell_text(row, 0)
    let queue = cell_text(row, 1)
    let payload = cell_text(row, 2)
    let message = @spec.Message::parse(payload)
    broker.publish(queue, message)
    let mark = "UPDATE " +
      self.table +
      " SET status = 'SENT' WHERE id = " +
      self.dialect.placeholder(1)
    let _ = self.driver.execute(mark, [@moondb.Value::Text(id)]) catch {
      error => raise @spec.Refused::Transport(got=error.to_string())
    }
    sent = sent + 1
  }
  sent
}
