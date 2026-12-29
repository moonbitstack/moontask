///|
async test "TK17: run_saga compensates completed steps in strict reverse order" {
  let log : Array[String] = []
  let steps = [
    @flow.SagaStep::new(
      "reserve_stock",
      fn() {
        log.push("+stock")
        Ok(Json::number(1))
      },
      compensate=fn(_) { log.push("-stock") },
    ),
    @flow.SagaStep::new(
      "charge_card",
      fn() {
        log.push("+charge")
        Ok(Json::number(2))
      },
      compensate=fn(_) { log.push("-charge") },
    ),
    @flow.SagaStep::new(
      "ship_order",
      fn() {
        log.push("+ship")
        Err("carrier down")
      },
      compensate=fn(_) { log.push("-ship") },
    ),
  ]
  match @flow.run_saga(steps) {
    @flow.SagaOutcome::Compensated(failed_step~, error~, compensated~) => {
      assert_eq(failed_step, "ship_order")
      assert_eq(error, "carrier down")
      assert_eq(compensated, ["charge_card", "reserve_stock"])
    }
    @flow.SagaOutcome::Committed(..) => fail("expected compensation")
  }
  assert_eq(log, ["+stock", "+charge", "+ship", "-charge", "-stock"])
}

///|
async test "TK18: DurableState sleep_until, memoized activity, and signals" {
  let st = @flow.DurableState::new()
  assert_false(st.sleep_until(1000L, 500L))
  assert_eq(st.wake_at(), Some(1000L))
  assert_true(st.sleep_until(1000L, 1000L))
  assert_eq(st.wake_at(), None)

  let mut calls = 0
  let v1 = st.activity("fetch-rate", fn() {
    calls = calls + 1
    Json::number(42)
  })
  let v2 = st.activity("fetch-rate", fn() {
    calls = calls + 1
    Json::number(99)
  })
  assert_eq(v1, Json::number(42))
  assert_eq(v2, Json::number(42))
  assert_eq(calls, 1)

  st.signal("approve", Json::boolean(true))
  st.signal("approve", Json::boolean(false))
  assert_eq(st.take_signal("approve"), Some(Json::boolean(true)))
  assert_eq(st.take_signal("approve"), Some(Json::boolean(false)))
  assert_eq(st.take_signal("approve"), None)
}
