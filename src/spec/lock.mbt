// Distributed leader-election lock contract and Beat overlap policy.

///|
/// What Beat does when a scheduled trigger fires while the previous run is
/// still in flight.
#derive(Eq, Debug)
pub(all) enum OverlapPolicy {
  /// Always enqueue the new run regardless of any previous run.
  Allow
  /// Drop the new trigger when a previous run is still active.
  Skip
  /// Cancel/replace the previous run with the new one.
  Replace
  /// Keep at most one pending trigger buffered behind the active run.
  BufferOne
}

///|
pub extend OverlapPolicy with Eq::{equal, not_equal}

///|
pub extend OverlapPolicy with Debug::{to_repr}

///|
/// Open lease-based leader election seam for multi-replica Beat deployments.
pub(open) trait LeaderLock {
  async fn acquire(Self, name : String, owner : String, ttl_ms : Int64) -> Bool raise Refused
  async fn renew(Self, name : String, owner : String, ttl_ms : Int64) -> Bool raise Refused
  async fn release(Self, name : String, owner : String) -> Unit raise Refused
}
