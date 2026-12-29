// Visibility-lease heartbeat loop for long-running worker tasks.

///|
/// Tracks heartbeat renewals for one in-flight task delivery.
pub struct Heartbeat {
  id : String
  clock : () -> Int64
  mut beats : Int32
  mut last_at : Int64
  mut stopped : Bool
}

///|
/// Create a heartbeat tracker started at `clock()`.
pub fn Heartbeat::new(id : String, clock : () -> Int64) -> Heartbeat {
  { id, clock, beats: 0, last_at: clock(), stopped: false, }
}

///|
/// Record an explicit renewal beat (e.g. from `ctx.heartbeat()`).
pub fn Heartbeat::beat(self : Heartbeat) -> Int64 {
  let at = (self.clock)()
  self.beats = self.beats + 1
  self.last_at = at
  at
}

///|
/// Number of renewals recorded for this task execution.
pub fn Heartbeat::count(self : Heartbeat) -> Int32 {
  self.beats
}

///|
/// Timestamp of the latest heartbeat renewal.
pub fn Heartbeat::last_at(self : Heartbeat) -> Int64 {
  self.last_at
}

///|
/// Stop the background renewal loop.
pub fn Heartbeat::stop(self : Heartbeat) -> Unit {
  self.stopped = true
}

///|
/// Whether `stop` has been called.
pub fn Heartbeat::is_stopped(self : Heartbeat) -> Bool {
  self.stopped
}

///|
/// Run periodic renewal callbacks every `interval_ms` until `hb.stop()` is called.
pub async fn Heartbeat::run_loop(
  self : Heartbeat,
  interval_ms : Int64,
  on_renew : async (String, Int64) -> Unit,
) -> Unit {
  let step = if interval_ms <= 0L { 10 } else { interval_ms.to_int() }
  while !self.stopped {
    @wait.nap(step)
    if self.stopped {
      break
    }
    let at = self.beat()
    on_renew(self.id, at)
  }
}
