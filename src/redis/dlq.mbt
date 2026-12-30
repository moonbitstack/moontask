// Redis dead-letter store implementing `@spec.DeadLetterStore` and idempotency
// key CAS helpers.

///|
/// Encode a `DeadLetter` record as JSON for Redis storage.
pub fn encode_dead(entry : @spec.DeadLetter) -> String {
  @moonjson.dumps(
    Json::object({
      "id": Json::string(entry.id),
      "queue": Json::string(entry.queue),
      "message": Json::string(entry.message.text()),
      "reason": Json::string(entry.reason),
      "retries": Json::number(entry.retries.to_double()),
      "failed_at": Json::number(entry.failed_at.to_double()),
      "worker": Json::string(entry.worker),
    }),
  )
}

///|
/// Decode a `DeadLetter` record from JSON.
pub fn decode_dead(text : String) -> @spec.DeadLetter raise @spec.Refused {
  let parsed = @moonjson.loads(text, flavor=@moonjson.commented) catch {
    _ => raise @spec.Refused::Malformed(got=text)
  }
  let obj = match parsed {
    Object(m) => m
    _ => raise @spec.Refused::Malformed(got=text)
  }
  let id = match obj.get("id") {
    Some(String(s)) => s
    _ => raise @spec.Refused::Malformed(got=text)
  }
  let queue = match obj.get("queue") {
    Some(String(s)) => s
    _ => "default"
  }
  let msg_text = match obj.get("message") {
    Some(String(s)) => s
    _ => raise @spec.Refused::Malformed(got=text)
  }
  let message = @spec.Message::parse(msg_text)
  let reason = match obj.get("reason") {
    Some(String(s)) => s
    _ => ""
  }
  let retries = match obj.get("retries") {
    Some(Number(n, ..)) => n.to_int()
    _ => 0
  }
  let failed_at = match obj.get("failed_at") {
    Some(Number(n, ..)) => n.to_int64()
    _ => 0L
  }
  let worker = match obj.get("worker") {
    Some(String(s)) => s
    _ => "worker"
  }
  { id, queue, message, reason, retries, failed_at, worker, }
}

///|
/// Redis hash-backed dead-letter store keyed by task id under `<prefix>:dlq`.
pub struct DeadStore {
  client : @moonredis.Client
  keys : Keys
}

///|
/// Create a dead-letter store beside `broker`.
pub fn Broker::dlq(self : Broker) -> DeadStore {
  { client: self.client, keys: self.keys, }
}

///|
fn DeadStore::hash_key(self : DeadStore) -> String {
  "\{self.keys.prefix}:dlq:entries"
}

///|
pub impl @spec.DeadLetterStore for DeadStore with fn dead_put(
  self : DeadStore,
  entry : @spec.DeadLetter,
) -> Unit raise @spec.Refused {
  let _ = self.client.hset(self.hash_key(), [(entry.id, encode_dead(entry))]) catch {
    error => raise refused(error)
  }
}

///|
pub impl @spec.DeadLetterStore for DeadStore with fn dead_list(
  self : DeadStore,
  queue? : String,
  limit~ : Int32,
) -> Array[@spec.DeadLetter] raise @spec.Refused {
  let all = self.client.hgetall(self.hash_key()) catch {
    error => raise refused(error)
  }
  let out = []
  for pair in all {
    let entry = decode_dead(pair.1)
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
pub impl @spec.DeadLetterStore for DeadStore with fn dead_take(
  self : DeadStore,
  id : String,
) -> @spec.DeadLetter? raise @spec.Refused {
  let raw = self.client.hget(self.hash_key(), id) catch {
    error => raise refused(error)
  }
  match raw {
    None => None
    Some(bytes) => {
      let _ = self.client.hdel(self.hash_key(), [id]) catch {
        error => raise refused(error)
      }
      Some(decode_dead(@utf8.decode_lossy(bytes[:])))
    }
  }
}

///|
pub impl @spec.DeadLetterStore for DeadStore with fn dead_purge(
  self : DeadStore,
  queue? : String,
  before? : Int64,
) -> Int64 raise @spec.Refused {
  let all = self.client.hgetall(self.hash_key()) catch {
    error => raise refused(error)
  }
  let doomed = []
  for pair in all {
    let entry = decode_dead(pair.1)
    let q_ok = match queue {
      Some(q) => entry.queue == q
      None => true
    }
    let t_ok = match before {
      Some(ts) => entry.failed_at < ts
      None => true
    }
    if q_ok && t_ok {
      doomed.push(entry.id)
    }
  }
  if doomed.length() == 0 {
    return 0L
  }
  self.client.hdel(self.hash_key(), doomed) catch {
    error => raise refused(error)
  }
}

///|
pub extend DeadStore with @spec.DeadLetterStore::{
  dead_put,
  dead_list,
  dead_take,
  dead_purge,
}
