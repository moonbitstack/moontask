// In-memory dead-letter store and replay helper.

///|
/// Pure in-memory implementation of `@spec.DeadLetterStore` for tests and
/// single-process deployments.
pub struct MemoryDeadLetter {
  entries : Array[@spec.DeadLetter]
}

///|
/// Create an empty in-memory dead-letter store.
pub fn MemoryDeadLetter::new() -> MemoryDeadLetter {
  { entries: [], }
}

///|
pub impl @spec.DeadLetterStore for MemoryDeadLetter with fn dead_put(
  self : MemoryDeadLetter,
  entry : @spec.DeadLetter,
) -> Unit raise @spec.Refused {
  self.entries.push(entry)
}

///|
pub impl @spec.DeadLetterStore for MemoryDeadLetter with fn dead_list(
  self : MemoryDeadLetter,
  queue? : String,
  limit~ : Int32,
) -> Array[@spec.DeadLetter] raise @spec.Refused {
  let out = []
  for entry in self.entries {
    match queue {
      Some(q) if entry.queue != q => continue
      _ => ()
    }
    if limit > 0 && out.length() >= limit {
      break
    }
    out.push(entry)
  }
  out
}

///|
pub impl @spec.DeadLetterStore for MemoryDeadLetter with fn dead_take(
  self : MemoryDeadLetter,
  id : String,
) -> @spec.DeadLetter? raise @spec.Refused {
  let mut idx = 0
  while idx < self.entries.length() {
    if self.entries[idx].id == id {
      return Some(self.entries.remove(idx))
    }
    idx = idx + 1
  }
  None
}

///|
pub impl @spec.DeadLetterStore for MemoryDeadLetter with fn dead_purge(
  self : MemoryDeadLetter,
  queue? : String,
  before? : Int64,
) -> Int64 raise @spec.Refused {
  let kept = []
  let mut purged = 0L
  for entry in self.entries {
    let queue_match = match queue {
      Some(q) => entry.queue == q
      None => true
    }
    let time_match = match before {
      Some(ts) => entry.failed_at < ts
      None => true
    }
    if queue_match && time_match {
      purged = purged + 1L
    } else {
      kept.push(entry)
    }
  }
  self.entries.clear()
  for entry in kept {
    self.entries.push(entry)
  }
  purged
}

///|
pub extend MemoryDeadLetter with @spec.DeadLetterStore::{
  dead_put,
  dead_list,
  dead_take,
  dead_purge,
}

///|
/// Remove a dead-letter entry by `id` and republish its message onto its
/// original queue with retry count reset to `0`.
pub async fn replay_dead(
  broker : &@spec.Broker,
  store : &@spec.DeadLetterStore,
  id : String,
) -> Bool raise @spec.Refused {
  match store.dead_take(id) {
    None => false
    Some(entry) => {
      let msg = { ..entry.message, retries: 0, eta: None, }
      broker.publish(entry.queue, msg)
      true
    }
  }
}
