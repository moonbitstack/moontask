// Dead-letter storage contract and record shape.

///|
/// A task message sealed after exhausting retries or being permanently refused.
#derive(Eq, Debug)
pub(all) struct DeadLetter {
  id : String
  queue : String
  message : Message
  reason : String
  retries : Int32
  failed_at : Int64
  worker : String
}

///|
pub extend DeadLetter with Eq::{equal, not_equal}

///|
pub extend DeadLetter with Debug::{to_repr}

///|
/// Construct a structured dead-letter record.
pub fn DeadLetter::new(
  message : Message,
  reason : String,
  failed_at : Int64,
  worker~ : String = "worker",
) -> DeadLetter {
  {
    id: message.id,
    queue: message.queue,
    message,
    reason,
    retries: message.retries,
    failed_at,
    worker,
  }
}

///|
/// Open seam for persistent dead-letter storage across memory, Redis, and SQL.
pub(open) trait DeadLetterStore {
  async fn dead_put(Self, entry : DeadLetter) -> Unit raise Refused
  async fn dead_list(Self, queue? : String, limit~ : Int32) -> Array[DeadLetter] raise Refused
  async fn dead_take(Self, id : String) -> DeadLetter? raise Refused
  async fn dead_purge(Self, queue? : String, before? : Int64) -> Int64 raise Refused
}
