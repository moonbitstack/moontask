// The beat: the process that sends periodic tasks.

///|
/// When a beat sends a task.
#derive(Eq, Debug)
pub(all) enum Schedule {
  /// Every `interval` milliseconds, measured from the last fire.
  Every(interval~ : Int64)
  /// On the boundaries a cron expression names.
  Cron(expr~ : @cron.Cron)
  /// Once, at `at`, in milliseconds since the epoch. A time already past fires
  /// on the first tick instead of never.
  At(at~ : Int64)
}

///|
pub extend Schedule with Eq::{not_equal, equal}

///|
pub extend Schedule with Debug::{to_repr}

///|
/// Every instant this schedule names in `[start, end)`, in order, up to `limit`
/// of them.
///
/// This is what a backfill walks: an interval counts from `start`, a cron
/// expression from the first boundary at or after it, and a one-off instant
/// only when it falls inside the window. A window that names more instants than
/// `limit` stops there rather than running for ever.
pub fn Schedule::within(
  self : Schedule,
  start : Int64,
  end : Int64,
  limit~ : Int32 = 10000,
) -> Array[Int64] {
  let out = []
  if start >= end || limit <= 0 {
    return out
  }
  match self {
    Every(interval~) => {
      if interval <= 0 {
        return out
      }
      let mut at = start
      while at < end && out.length() < limit {
        out.push(at)
        at = at + interval
      }
    }
    At(at~) => if at >= start && at < end { out.push(at) }
    Cron(expr~) => {
      // `next` is strict, so the search starts a millisecond before the window
      // to keep a boundary that lands exactly on `start`.
      let mut cursor = start - 1L
      while out.length() < limit {
        match cron_next(expr, cursor) {
          Some(at) =>
            if at >= end {
              break
            } else {
              out.push(at)
              cursor = at
            }
          None => break
        }
      }
    }
  }
  out
}

///|
/// The first time this schedule fires at or after `now`.
pub fn Schedule::first(self : Schedule, now : Int64) -> Int64 {
  match self {
    Every(interval~) => now + interval
    At(at~) => if at > now { at } else { now }
    Cron(expr~) =>
      match cron_next(expr, now) {
        Some(at) => at
        // An expression that will never match again is treated as one that has
        // already fired; the beat drops the entry rather than spinning on it.
        None => now
      }
  }
}

///|
/// The first time this schedule fires strictly after `at`, or `None` when it
/// never fires again.
pub fn Schedule::after(self : Schedule, at : Int64) -> Int64? {
  match self {
    Every(interval~) => Some(at + interval)
    At(_) => None
    Cron(expr~) => cron_next(expr, at)
  }
}

///|
/// The next boundary of `expr` after `at`, in milliseconds.
fn cron_next(expr : @cron.Cron, at : Int64) -> Int64? {
  let moment = moment_of(at)
  match moment {
    Some(moment) =>
      match expr.next(moment) {
        Some(next) => milliseconds_of(next)
        None => None
      }
    None => None
  }
}

///|
/// An instant from milliseconds since the epoch.
pub fn moment_of(at : Int64) -> @moondate.Moment? {
  let seconds = if at >= 0L { at / 1000L } else { (at - 999L) / 1000L }
  let nano = ((at - seconds * 1000L) * 1000000L).to_int()
  Some(@moondate.Moment::of_epoch(seconds, nano~, zone=@moondate.Utc))
}

///|
/// Milliseconds since the epoch of an instant.
pub fn milliseconds_of(moment : @moondate.Moment) -> Int64? {
  match moment.timestamp() {
    Some(seconds) => Some((seconds * 1000.0).round().to_int64())
    None => None
  }
}

///|
/// One thing the beat sends.
struct BeatEntry {
  name : String
  message : @spec.Message
  schedule : Schedule
  overlap : @spec.OverlapPolicy
  mut next : Int64?
  mut paused : Bool
}

///|
/// The object that sends tasks on a schedule.
pub struct Beat {
  app : App
  entries : Array[BeatEntry]
  mut stopping : Bool
  mut lock : &@spec.LeaderLock?
  mut owner : String
  mut lock_ttl_ms : Int64
}

///|
/// A beat on `app` with nothing scheduled.
pub fn App::beat(self : App) -> Beat {
  {
    app: self,
    entries: [],
    stopping: false,
    lock: None,
    owner: "beat",
    lock_ttl_ms: 30000L,
  }
}

///|
/// Attach a distributed `@spec.LeaderLock` for active-standby Beat election.
pub fn Beat::with_leader_lock(
  self : Beat,
  lock : &@spec.LeaderLock,
  owner~ : String = "beat",
  ttl_ms~ : Int64 = 30000L,
) -> Beat {
  self.lock = Some(lock)
  self.owner = owner
  self.lock_ttl_ms = ttl_ms
  self
}

///|
/// Schedule `task` with `args` under `name`.
pub fn[A : ToJson, R] Beat::add(
  self : Beat,
  name : String,
  task : Task[A, R],
  args : A,
  schedule : Schedule,
  overlap~ : @spec.OverlapPolicy = @spec.OverlapPolicy::Allow,
) -> Unit {
  let message = task.compose(args)
  let next = Some(schedule.first(self.app.now()))
  self.entries.push({ name, message, schedule, overlap, next, paused: false, })
}

///|
/// Pause a named schedule entry so ticks skip firing it.
pub fn Beat::pause(self : Beat, name : String) -> Bool {
  for entry in self.entries {
    if entry.name == name {
      entry.paused = true
      return true
    }
  }
  false
}

///|
/// Resume a paused schedule entry.
pub fn Beat::unpause(self : Beat, name : String) -> Bool {
  for entry in self.entries {
    if entry.name == name {
      entry.paused = false
      return true
    }
  }
  false
}

///|
/// Immediately publish a named schedule entry regardless of next due time.
pub async fn Beat::trigger_now(
  self : Beat,
  name : String,
) -> Bool raise @spec.Refused {
  for entry in self.entries {
    if entry.name == name {
      self.app.broker.publish(entry.message.queue, { ..entry.message, })
      return true
    }
  }
  false
}

///|
/// Overlap policy registered for `name`, if present.
pub fn Beat::overlap_of(self : Beat, name : String) -> @spec.OverlapPolicy? {
  for entry in self.entries {
    if entry.name == name {
      return Some(entry.overlap)
    }
  }
  None
}

///|
/// Resolve whether a due trigger should fire given whether the prior run is active.
pub fn resolve_overlap(
  policy : @spec.OverlapPolicy,
  prior_active : Bool,
) -> (Bool, Bool) {
  match (policy, prior_active) {
    (@spec.OverlapPolicy::Allow, _) => (true, false)
    (@spec.OverlapPolicy::Skip, true) => (false, false)
    (@spec.OverlapPolicy::Skip, false) => (true, false)
    (@spec.OverlapPolicy::Replace, _) => (true, false)
    (@spec.OverlapPolicy::BufferOne, true) => (false, true)
    (@spec.OverlapPolicy::BufferOne, false) => (true, false)
  }
}

///|
/// The entry names and when each fires next, soonest first.
pub fn Beat::pending(self : Beat) -> Array[(String, Int64)] {
  let pending = []
  for entry in self.entries {
    match entry.next {
      Some(at) => pending.push((entry.name, at))
      None => ()
    }
  }
  pending.sort_by(fn(left, right) { left.1.compare(right.1) })
  pending
}

///|
/// Stop after the tick in progress.
pub fn Beat::stop(self : Beat) -> Unit {
  self.stopping = true
}

///|
/// Send due entries, then wait for the next one. Runs until `stop`.
pub async fn Beat::run(self : Beat) -> Unit raise @spec.Refused {
  while !self.stopping {
    let is_leader = match self.lock {
      None => true
      Some(lock) => lock.acquire("moontask:beat", self.owner, self.lock_ttl_ms)
    }
    let now = self.app.now()
    let due = []
    let mut next_at = now + 50L
    if is_leader {
      for entry in self.entries {
        if entry.paused {
          continue
        }
        match entry.next {
          Some(at) =>
            if at <= now {
              due.push(entry)
            } else if at < next_at {
              next_at = at
            }
          None => ()
        }
      }
      for entry in due {
        if !entry.message.is_expired(now) {
          self.app.broker.publish(entry.message.queue, { ..entry.message, })
        }
        entry.next = entry.schedule.after(entry.next.unwrap_or(now))
      }
    }
    let wait = if next_at <= now { 1L } else { next_at - now }
    @wait.nap(if wait > 50L { 50 } else { wait.to_int() })
  }
}
