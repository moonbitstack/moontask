///|
test "moontask formal laws" {
  assert_eq(@laws.available_worker_slots(2, 8), 6)
  assert_true(@laws.can_dispatch(2, 8))
  assert_false(@laws.can_dispatch(8, 8))
  assert_eq(@laws.clamp_backoff_ms(500, 30000), 500)
  assert_eq(@laws.clamp_backoff_ms(99000, 30000), 30000)
  assert_eq(@laws.zero_running_all_slots(8), 8)
  assert_eq(@laws.zero_running_all_slots(0), 0)
}
