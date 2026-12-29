// State-aware idempotency deduplication window (`UniquePolicy`).

///|
/// Deduplication rule for rejecting or coalescing duplicate task submissions.
#derive(Eq, Debug)
pub(all) struct UniquePolicy {
  /// Optional explicit idempotency key; empty means derive from task name + args.
  key : String
  /// Window duration in milliseconds during which duplicates collapse.
  ttl_ms : Int64
}

///|
pub extend UniquePolicy with Eq::{equal, not_equal}

///|
pub extend UniquePolicy with Debug::{to_repr}

///|
/// Build a unique-task policy with `ttl_ms` window.
pub fn UniquePolicy::new(
  key~ : String = "",
  ttl_ms~ : Int64 = 60000L,
) -> UniquePolicy {
  { key, ttl_ms, }
}

///|
struct DedupEntry {
  task_id : String
  expires_at : Int64
}

///|
/// In-memory idempotency window mapping unique keys to active task ids.
pub struct DedupWindow {
  entries : Map[String, DedupEntry]
}

///|
/// Create an empty deduplication window.
pub fn DedupWindow::new() -> DedupWindow {
  { entries: Map([]), }
}

///|
/// Look up the active task id for `key` at `now`, purging if expired.
pub fn DedupWindow::lookup(
  self : DedupWindow,
  key : String,
  now : Int64,
) -> String? {
  match self.entries.get(key) {
    None => None
    Some(entry) =>
      if now >= entry.expires_at {
        self.entries.remove(key)
        None
      } else {
        Some(entry.task_id)
      }
  }
}

///|
/// Attempt to claim `key` for `task_id` with window `ttl_ms` at `now`.
///
/// Returns `Ok(task_id)` when newly claimed, or `Err(existing_task_id)` when
/// an unexpired claim already holds the key so callers share the in-flight handle.
pub fn DedupWindow::claim(
  self : DedupWindow,
  key : String,
  task_id : String,
  ttl_ms : Int64,
  now : Int64,
) -> Result[String, String] {
  match self.lookup(key, now) {
    Some(existing) => Err(existing)
    None => {
      self.entries[key] = { task_id, expires_at: now + ttl_ms, }
      Ok(task_id)
    }
  }
}

///|
/// Release `key` explicitly once the task reaches a terminal state.
pub fn DedupWindow::release(self : DedupWindow, key : String) -> Unit {
  self.entries.remove(key)
}

///|
/// Remove all expired entries at `now` and return the number purged.
pub fn DedupWindow::prune(self : DedupWindow, now : Int64) -> Int32 {
  let doomed = []
  for key, entry in self.entries {
    if now >= entry.expires_at {
      doomed.push(key)
    }
  }
  for key in doomed {
    self.entries.remove(key)
  }
  doomed.length()
}

///|
/// Count active unexpired deduplication entries at `now`.
pub fn DedupWindow::active_count(self : DedupWindow, now : Int64) -> Int32 {
  let _ = self.prune(now)
  self.entries.length()
}
