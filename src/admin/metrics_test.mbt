///|
test "TK13: render_metrics outputs valid OpenMetrics text" {
  let queues : Array[@tspec.QueueInfo] = [
    { name: "default", ready: 3L, delayed: 1L, unacked: 2L, },
  ]
  let text = @admin.render_metrics(queues, dead_count=4L)
  assert_true(text.contains("moontask_queue_ready"))
  assert_true(text.contains("moontask_queue_delayed"))
  assert_true(text.contains("moontask_queue_unacked"))
  assert_true(text.contains("moontask_dlq_entries 4"))
  assert_true(text.contains("# EOF"))
}
