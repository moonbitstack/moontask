///|
test "TK16: SQL outbox and queue DDL/SKIP LOCKED across dialects" {
  assert_true(
    @sql.outbox_select_sql(@moondb.Dialect::Postgres, "outbox", 10).contains(
      "FOR UPDATE SKIP LOCKED",
    ),
  )
  assert_true(
    @sql.outbox_select_sql(@moondb.Dialect::Mysql, "outbox", 10).contains(
      "FOR UPDATE SKIP LOCKED",
    ),
  )
  assert_false(
    @sql.outbox_select_sql(@moondb.Dialect::Sqlite, "outbox", 10).contains(
      "SKIP LOCKED",
    ),
  )
  assert_true(
    @sql.queue_claim_sql(@moondb.Dialect::Postgres, "jobs").contains(
      "FOR UPDATE SKIP LOCKED",
    ),
  )
  assert_true(
    @sql.outbox_ddl(@moondb.Dialect::Sqlite, "outbox").contains(
      "CREATE TABLE IF NOT EXISTS",
    ),
  )
  assert_true(
    @sql.queue_ddl(@moondb.Dialect::Mysql, "jobs").contains("LONGTEXT"),
  )
  assert_true(
    @sql.lock_ddl(@moondb.Dialect::Postgres, "locks").contains(
      "expires_at BIGINT",
    ),
  )
}
