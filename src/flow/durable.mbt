// Durable execution primitives: checkpointed sleep timers, memoized activities,
// and external asynchronous signal queues.

///|
/// Durable workflow execution state persisted across worker restarts.
pub struct DurableState {
  /// Memoized activity results keyed by activity id.
  activities : Map[String, Json]
  /// Pending external signals keyed by signal name (FIFO queues).
  signals : Map[String, Array[Json]]
  /// When set, the workflow is suspended until this epoch millisecond timestamp.
  mut wake_at : Int64?
}

///|
/// Create an empty durable execution state.
pub fn DurableState::new() -> DurableState {
  { activities: Map([]), signals: Map([]), wake_at: None, }
}

///|
/// Suspend execution until `at_ms` without holding a worker coroutine.
///
/// Returns `true` when `now_ms` has reached or passed `at_ms` (ready to resume);
/// returns `false` and records `wake_at` when still sleeping.
pub fn DurableState::sleep_until(
  self : DurableState,
  at_ms : Int64,
  now_ms : Int64,
) -> Bool {
  if now_ms >= at_ms {
    self.wake_at = None
    true
  } else {
    self.wake_at = Some(at_ms)
    false
  }
}

///|
/// Earliest timestamp the workflow is waiting to wake at, if sleeping.
pub fn DurableState::wake_at(self : DurableState) -> Int64? {
  self.wake_at
}

///|
/// Run an idempotent activity once and cache its result so replays skip the
/// side effect entirely.
pub async fn DurableState::activity(
  self : DurableState,
  key : String,
  action : async () -> Json,
) -> Json {
  match self.activities.get(key) {
    Some(cached) => cached
    None => {
      let value = action()
      self.activities[key] = value
      value
    }
  }
}

///|
/// Enqueue an external signal payload for `name`.
pub fn DurableState::signal(
  self : DurableState,
  name : String,
  payload : Json,
) -> Unit {
  match self.signals.get(name) {
    Some(q) => q.push(payload)
    None => self.signals[name] = [payload]
  }
}

///|
/// Pop the next buffered signal payload for `name`, if available.
pub fn DurableState::take_signal(self : DurableState, name : String) -> Json? {
  match self.signals.get(name) {
    Some(q) if q.length() > 0 => Some(q.remove(0))
    _ => None
  }
}
