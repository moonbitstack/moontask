///|
test "TK07: Policy::resolve merges Preset < TaskConfig < Flat via moonknob" {
  let cfg = @moontask.TaskConfig::new(queue="orders", retries=2, acks_late=true)
  let resolved = @moontask.Policy::resolve(config=cfg, retries=5)
  assert_eq(resolved.queue, "orders")
  assert_eq(resolved.retries, 5)
  assert_eq(resolved.acks_late, true)
  assert_eq(resolved.ignore_result, false)
  assert_false(@moontask.should_retry_class(@moonward.ErrorClass::Refused))
  assert_true(@moontask.should_retry_class(@moonward.ErrorClass::Broken))
  assert_true(@moontask.should_retry_class(@moonward.ErrorClass::Exceeded))
}

///|
test "TK08: Heartbeat renewals and Bulkhead per-queue isolation" {
  let mut now = 1000L
  let hb = @moontask.Heartbeat::new("t1", fn() { now })
  assert_eq(hb.count(), 0)
  now = 2000L
  assert_eq(hb.beat(), 2000L)
  assert_eq(hb.count(), 1)
  assert_eq(hb.last_at(), 2000L)
  hb.stop()
  assert_true(hb.is_stopped())

  let bh = @moontask.Bulkhead::new(default_limit=1)
  let l1 = bh.try_acquire("slow", 1000L)
  assert_true(l1 is Some(_))
  // Slow queue is saturated, but fast queue still acquires immediately.
  assert_true(bh.try_acquire("slow", 1000L) is None)
  assert_true(bh.try_acquire("fast", 1000L) is Some(_))
  assert_eq(bh.flying("slow"), 1)
  assert_eq(bh.flying("fast"), 1)
}

///|
test "TK21: FenceGuard rejects stale epochs" {
  let guard_ = @moontask.FenceGuard::new()
  let e1 = guard_.next_epoch("job-1")
  assert_eq(e1, 1L)
  let e2 = guard_.next_epoch("job-1")
  assert_eq(e2, 2L)
  assert_false(guard_.accept("job-1", e1))
  assert_false(guard_.accept("job-1", 0L))
  assert_true(guard_.accept("job-1", e2))
  assert_true(guard_.accept("job-1", 5L))
  assert_eq(guard_.current("job-1"), 5L)
  guard_.release("job-1")
  assert_eq(guard_.current("job-1"), 0L)
}

///|
test "TK20: DedupWindow coalesces duplicates inside TTL and expires cleanly" {
  let win = @moontask.DedupWindow::new()
  assert_eq(win.claim("order:42", "id-1", 1000L, 100L), Ok("id-1"))
  assert_eq(win.claim("order:42", "id-2", 1000L, 500L), Err("id-1"))
  assert_eq(win.active_count(500L), 1)
  // After TTL expires, new claim succeeds.
  assert_eq(win.claim("order:42", "id-3", 1000L, 1100L), Ok("id-3"))
  assert_eq(win.lookup("order:42", 1200L), Some("id-3"))
  win.release("order:42")
  assert_eq(win.active_count(1200L), 0)
}

///|
async test "TK10: MemoryLock mutual exclusion and OverlapPolicy resolution" {
  let mut now = 0L
  let lock = @moontask.MemoryLock::new(fn() { now })
  assert_true(lock.acquire("beat", "node-a", 1000L))
  assert_false(lock.acquire("beat", "node-b", 1000L))
  assert_true(lock.renew("beat", "node-a", 1000L))
  assert_false(lock.renew("beat", "node-b", 1000L))
  now = 1500L
  assert_true(lock.acquire("beat", "node-b", 1000L))
  lock.release("beat", "node-b")
  assert_true(lock.acquire("beat", "node-a", 1000L))

  assert_eq(
    @moontask.resolve_overlap(@spec.OverlapPolicy::Allow, true),
    (true, false),
  )
  assert_eq(
    @moontask.resolve_overlap(@spec.OverlapPolicy::Skip, true),
    (false, false),
  )
  assert_eq(
    @moontask.resolve_overlap(@spec.OverlapPolicy::Replace, true),
    (true, false),
  )
  assert_eq(
    @moontask.resolve_overlap(@spec.OverlapPolicy::BufferOne, true),
    (false, true),
  )
}

///|
async test "TK19: MemoryDeadLetter list, purge, and replay_dead" {
  let mem = @moontask.MemoryBroker::new(clock=fn() { 100L })
  let dlq = @moontask.MemoryDeadLetter::new()
  let msg = @spec.Message::new("m1", "emails.send", Json::string("hi"))
  dlq.dead_put(@spec.DeadLetter::new(msg, "boom", 100L))
  assert_eq(dlq.dead_list(limit=10).length(), 1)
  assert_true(@moontask.replay_dead(mem, dlq, "m1"))
  assert_eq(dlq.dead_list(limit=10).length(), 0)
  let d = mem.consume(["default"], prefetch=1)
  assert_eq(d.message.id, "m1")
  assert_eq(d.message.retries, 0)
  mem.ack(d)
  dlq.dead_put(@spec.DeadLetter::new(msg, "old", 50L))
  dlq.dead_put(@spec.DeadLetter::new({ ..msg, id: "m2", }, "new", 200L))
  assert_eq(dlq.dead_purge(before=100L), 1L)
  assert_eq(dlq.dead_list(limit=10).length(), 1)
}
