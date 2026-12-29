// W3C `traceparent` / `tracestate` context propagation via `@moontel`.

///|
/// Trace context carried alongside a task message across broker hops.
#derive(Eq, Debug)
pub(all) struct TraceCarrier {
  traceparent : String?
  tracestate : String?
}

///|
pub extend TraceCarrier with Eq::{equal, not_equal}

///|
pub extend TraceCarrier with Debug::{to_repr}

///|
/// Extract a `TraceCarrier` from HTTP or messaging header pairs.
pub fn extract_headers(headers : Array[(String, String)]) -> TraceCarrier {
  let mut tp : String? = None
  let mut ts : String? = None
  for pair in headers {
    let k = pair.0.to_lower()
    if k == @moontel.traceparent_header {
      tp = Some(pair.1)
    } else if k == @moontel.tracestate_header {
      ts = Some(pair.1)
    }
  }
  { traceparent: tp, tracestate: ts, }
}

///|
/// Inject a `TraceCarrier` into outgoing header pairs for downstream propagation.
pub fn inject_headers(
  headers : Array[(String, String)],
  carrier : TraceCarrier,
) -> Array[(String, String)] {
  let out = headers.copy()
  match carrier.traceparent {
    Some(tp) => out.push((@moontel.traceparent_header, tp))
    None => ()
  }
  match carrier.tracestate {
    Some(ts) => out.push((@moontel.tracestate_header, ts))
    None => ()
  }
  out
}

///|
/// Validate whether `carrier` contains a syntactically valid W3C `traceparent`.
pub fn is_valid_trace(carrier : TraceCarrier) -> Bool {
  match carrier.traceparent {
    Some(tp) => {
      let _ = @moontel.parse_traceparent(tp[:]) catch { _ => return false }
      true
    }
    None => false
  }
}

///|
/// OpenTelemetry Messaging Semantic Convention attributes for a task delivery.
pub fn messaging_attributes(
  system : String,
  message : @spec.Message,
) -> Array[(String, String)] {
  [
    ("messaging.system", system),
    ("messaging.operation.name", "process"),
    ("messaging.destination.name", message.queue),
    ("messaging.message.id", message.id),
    ("moontask.task.name", message.name),
    ("moontask.task.retries", message.retries.to_string()),
  ]
}
