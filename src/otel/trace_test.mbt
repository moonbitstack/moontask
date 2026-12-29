///|
test "TK22: W3C traceparent/tracestate propagation and attributes" {
  let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let carrier = @otel.extract_headers([
    ("Traceparent", tp),
    ("tracestate", "vendor=abc"),
  ])
  assert_eq(carrier.traceparent, Some(tp))
  assert_eq(carrier.tracestate, Some("vendor=abc"))
  assert_true(@otel.is_valid_trace(carrier))
  let out = @otel.inject_headers([("x-custom", "1")], carrier)
  assert_eq(out.length(), 3)
  assert_false(
    @otel.is_valid_trace({ traceparent: Some("bad"), tracestate: None, }),
  )

  let msg = @spec.Message::new("id-7", "billing.charge", Json::null())
  let attrs = @otel.messaging_attributes("moontask", msg)
  assert_true(attrs.contains(("messaging.destination.name", "default")))
  assert_true(attrs.contains(("messaging.message.id", "id-7")))
}
