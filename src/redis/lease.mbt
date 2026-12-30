// Visibility recovery, Celery unacked restoration, and Redis Streams
// consumer-group lease helpers (`XREADGROUP`/`XAUTOCLAIM`).

///|
/// Give back everything a consumer that stopped without settling was holding.
pub async fn Broker::recover(self : Broker) -> Int64 raise @spec.Refused {
  let mut moved = 0L
  if self.keys.is_celery() {
    moved = moved + self.recover_celery()
  }
  let live = Map([])
  let mut cursor = "0"
  while true {
    let (next, keys) = self.client.scan(
      cursor,
      pattern=self.keys.lease_pattern(),
      count=128,
      kind="string",
    ) catch {
      error => raise refused(error)
    }
    for key in keys {
      live[self.keys.consumer_of_lease(key)] = ()
    }
    cursor = next
    if cursor == "0" {
      break
    }
  }
  let mut cursor = "0"
  while true {
    let (next, keys) = self.client.scan(
      cursor,
      pattern=self.keys.inflight_pattern(),
      count=128,
      kind="list",
    ) catch {
      error => raise refused(error)
    }
    for key in keys {
      let consumer = self.keys.consumer_of_inflight(key)
      if live.contains(consumer) {
        continue
      }
      let queue = self.queue_of_inflight(key)
      let held = self.client.lrange(key, 0, -1) catch {
        error => raise refused(error)
      }
      for payload in held {
        let text = @utf8.decode_lossy(payload[:])
        let _ = self.client.rpush(self.keys.ready(queue), [text]) catch {
          error => raise refused(error)
        }
        moved = moved + 1L
      }
      let _ = self.client.del([key]) catch { error => raise refused(error) }
    }
    cursor = next
    if cursor == "0" {
      break
    }
  }
  moved
}

///|
/// Restore the reservations Celery's table says have been held too long.
async fn Broker::recover_celery(self : Broker) -> Int64 raise @spec.Refused {
  let mutex = unacked_mutex()
  let held = self.client.set(mutex, "1", px=5000L, nx=true) catch {
    error => raise refused(error)
  }
  if !held {
    return 0L
  }
  let ceiling = seconds_of((self.clock)() - self.visibility)
  let outcome : Result[Int64, @spec.Refused] = try {
    let expired = self.client.zrangebyscore_scores(
      unacked_index(),
      "-inf",
      ceiling.to_string(),
      count=64,
    )
    let mut moved = 0L
    for entry in expired {
      let tag = entry.0
      let reservation = self.client.hget(unacked(), tag)
      match reservation {
        Some(bytes) => {
          let text = @utf8.decode_lossy(bytes[:])
          self.restore(text)
          moved = moved + 1L
        }
        None => ()
      }
      self.forget(tag)
    }
    Ok(moved)
  } catch {
    error => Err(@spec.Refused::Transport(got=@debug.to_string(error)))
  }
  let _ = self.client.del([mutex]) catch { _ => 0L }
  match outcome {
    Ok(moved) => moved
    Err(error) => raise error
  }
}

///|
async fn Broker::restore(
  self : Broker,
  text : String,
) -> Unit raise @spec.Refused {
  let entry = @moonjson.loads(text, flavor=@moonjson.commented) catch {
    _ => raise @spec.Refused::Malformed(got=text)
  }
  let parts = match entry {
    Array(parts) => parts
    _ => raise @spec.Refused::Malformed(got="a reservation is a triple")
  }
  if parts.length() < 3 {
    raise @spec.Refused::Malformed(got="a reservation is a triple")
  }
  let raw = match parts[0] {
    Object(fields) => {
      let headers = match fields.get("headers") {
        Some(Object(headers)) => headers
        _ => Map([])
      }
      headers["redelivered"] = Json::boolean(true)
      fields["headers"] = Json::object(headers)
      Json::object(fields)
    }
    other => other
  }
  let queue = match parts[2] {
    String(queue) => queue
    _ => raise @spec.Refused::Malformed(got="a reservation names no queue")
  }
  let priority = match raw {
    Object(fields) =>
      match fields.get("properties") {
        Some(Object(properties)) =>
          match properties.get("priority") {
            Some(Number(value, ..)) => value.to_int()
            _ => 0
          }
        _ => 0
      }
    _ => 0
  }
  let _ = self.client.rpush(self.keys.ready_pri(queue, priority), [
    @moonjson.dumps(raw),
  ]) catch {
    error => raise refused(error)
  }
}

///|
fn Broker::queue_of_inflight(self : Broker, key : String) -> String {
  let rest = strip_prefix(key, "\{self.keys.prefix}:p:")
  match rest[:].find(":") {
    Some(at) => rest.unsafe_substring(start=at + 1, end=rest.length())
    None => "default"
  }
}

///|
/// Stream key for Redis Streams consumer-group mode.
pub fn Keys::stream(self : Keys, queue : String) -> String {
  "\{self.prefix}:s:\{queue}"
}

///|
/// Dead-letter stream key for a queue.
pub fn Keys::dlq(self : Keys, queue : String) -> String {
  "\{self.prefix}:dlq:\{queue}"
}

///|
/// Build an `XREADGROUP` command vector for claiming new stream entries.
pub fn xreadgroup_args(
  stream : String,
  group : String,
  consumer : String,
  count~ : Int32 = 1,
  block_ms~ : Int64 = 100L,
) -> Array[String] {
  [
    "XREADGROUP",
    "GROUP",
    group,
    consumer,
    "COUNT",
    count.to_string(),
    "BLOCK",
    block_ms.to_string(),
    "STREAMS",
    stream,
    ">",
  ]
}

///|
/// Build an `XAUTOCLAIM` command vector for reclaiming idle pending entries.
pub fn xautoclaim_args(
  stream : String,
  group : String,
  consumer : String,
  min_idle_ms : Int64,
  start_id~ : String = "0-0",
  count~ : Int32 = 16,
) -> Array[String] {
  [
    "XAUTOCLAIM",
    stream,
    group,
    consumer,
    min_idle_ms.to_string(),
    start_id,
    "COUNT",
    count.to_string(),
  ]
}

///|
/// Build an `XACK` command vector for acknowledging a stream entry.
pub fn xack_args(stream : String, group : String, id : String) -> Array[String] {
  ["XACK", stream, group, id]
}
