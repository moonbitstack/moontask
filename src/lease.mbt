// Monotonic fencing-token guard against stale zombie worker writes.

///|
/// Tracks the highest issued lease `epoch` per task id.
///
/// Each redelivery increments the epoch via `next_epoch`. A result write or
/// ack carrying an epoch strictly lower than the current epoch is rejected so
/// a slow worker waking up after GC/network pause cannot overwrite a newer
/// worker's outcome.
pub struct FenceGuard {
  epochs : Map[String, Int64]
}

///|
/// Create an empty fencing guard.
pub fn FenceGuard::new() -> FenceGuard {
  { epochs: Map([]), }
}

///|
/// Issue the next strictly increasing fencing epoch for `id`.
pub fn FenceGuard::next_epoch(self : FenceGuard, id : String) -> Int64 {
  let next = self.epochs.get(id).unwrap_or(0L) + 1L
  self.epochs[id] = next
  next
}

///|
/// Return the highest epoch issued for `id`, or `0` if unseen.
pub fn FenceGuard::current(self : FenceGuard, id : String) -> Int64 {
  self.epochs.get(id).unwrap_or(0L)
}

///|
/// Accept a write carrying `epoch` only when it is not stale (`epoch >= current`).
///
/// Returns `true` and advances the recorded epoch if accepted; returns `false`
/// when a newer delivery has already fenced this attempt out.
pub fn FenceGuard::accept(
  self : FenceGuard,
  id : String,
  epoch : Int64,
) -> Bool {
  let cur = self.epochs.get(id).unwrap_or(0L)
  if epoch < cur || epoch <= 0L {
    return false
  }
  if epoch > cur {
    self.epochs[id] = epoch
  }
  true
}

///|
/// Clear fencing state for a finalized task id.
pub fn FenceGuard::release(self : FenceGuard, id : String) -> Unit {
  self.epochs.remove(id)
}

///|
struct LockLease {
  owner : String
  expires_at : Int64
}

///|
/// In-memory lease-based `@spec.LeaderLock` for tests and single-node Beat.
pub struct MemoryLock {
  clock : () -> Int64
  leases : Map[String, LockLease]
}

///|
/// Create an in-memory leader lock using `clock`.
pub fn MemoryLock::new(clock : () -> Int64) -> MemoryLock {
  { clock, leases: Map([]), }
}

///|
pub impl @spec.LeaderLock for MemoryLock with fn acquire(
  self : MemoryLock,
  name : String,
  owner : String,
  ttl_ms : Int64,
) -> Bool raise @spec.Refused {
  let now = (self.clock)()
  match self.leases.get(name) {
    Some(cur) if cur.owner != owner && now < cur.expires_at => false
    _ => {
      self.leases[name] = { owner, expires_at: now + ttl_ms, }
      true
    }
  }
}

///|
pub impl @spec.LeaderLock for MemoryLock with fn renew(
  self : MemoryLock,
  name : String,
  owner : String,
  ttl_ms : Int64,
) -> Bool raise @spec.Refused {
  let now = (self.clock)()
  match self.leases.get(name) {
    Some(cur) if cur.owner == owner && now < cur.expires_at => {
      self.leases[name] = { owner, expires_at: now + ttl_ms, }
      true
    }
    _ => false
  }
}

///|
pub impl @spec.LeaderLock for MemoryLock with fn release(
  self : MemoryLock,
  name : String,
  owner : String,
) -> Unit raise @spec.Refused {
  match self.leases.get(name) {
    Some(cur) if cur.owner == owner => self.leases.remove(name)
    _ => ()
  }
}

///|
pub extend MemoryLock with @spec.LeaderLock::{acquire, renew, release}
