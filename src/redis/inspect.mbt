// Queue inspection (`@spec.Inspector`) for the Redis broker.

///|
pub impl @spec.Inspector for Broker with fn queues(self : Broker) -> Array[
  @spec.QueueInfo,
] raise @spec.Refused {
  let names = Map([])
  let known = self.client.smembers(self.keys.known()) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
  for queue in known {
    names[queue] = ()
  }
  let mut cursor = "0"
  while true {
    let (next, keys) = self.client.scan(
      cursor,
      pattern=self.keys.ready_pattern(),
      count=256,
      kind="list",
    ) catch {
      error => raise @spec.Refused::Transport(got=@debug.to_string(error))
    }
    for key in keys {
      names[self.keys.queue_of_ready(key)] = ()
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
      count=256,
      kind="list",
    ) catch {
      error => raise @spec.Refused::Transport(got=@debug.to_string(error))
    }
    for key in keys {
      names[self.queue_of_inflight(key)] = ()
    }
    cursor = next
    if cursor == "0" {
      break
    }
  }
  let held_by_queue = Map([])
  if self.keys.is_celery() {
    let held = self.client.hgetall(unacked()) catch {
      error => raise @spec.Refused::Transport(got=@debug.to_string(error))
    }
    for entry in held {
      let decoded = @moonjson.loads(entry.1, flavor=@moonjson.commented) catch {
        _ => Json::null()
      }
      let parts = match decoded {
        Array(parts) => parts
        _ => []
      }
      if parts.length() > 2 {
        match parts[2] {
          String(queue) =>
            held_by_queue[queue] = held_by_queue.get(queue).unwrap_or(0L) + 1L
          _ => ()
        }
      }
    }
  }
  let info = []
  for name, _ in names {
    let ready = if self.keys.is_celery() {
      let mut total = 0L
      for step in priority_steps() {
        total = total +
          (self.client.llen(self.keys.ready_pri(name, step)) catch {
            error => raise @spec.Refused::Transport(got=@debug.to_string(error))
          })
      }
      total
    } else {
      self.client.llen(self.keys.ready(name)) catch {
        error => raise @spec.Refused::Transport(got=@debug.to_string(error))
      }
    }
    let delayed = self.client.zcard(self.keys.delayed(name)) catch {
      error => raise @spec.Refused::Transport(got=@debug.to_string(error))
    }
    let mut unacked = held_by_queue.get(name).unwrap_or(0L)
    let mut cursor = "0"
    while true {
      let (next, keys) = self.client.scan(
        cursor,
        pattern=self.keys.inflight_pattern(),
        count=256,
        kind="list",
      ) catch {
        error => raise @spec.Refused::Transport(got=@debug.to_string(error))
      }
      for key in keys {
        if self.queue_of_inflight(key) == name {
          let held = self.client.llen(key) catch {
            error => raise @spec.Refused::Transport(got=@debug.to_string(error))
          }
          unacked = unacked + held
        }
      }
      cursor = next
      if cursor == "0" {
        break
      }
    }
    info.push(@spec.QueueInfo::{ name, ready, delayed, unacked, })
  }
  info
}

///|
pub impl @spec.Inspector for Broker with fn peek(
  self : Broker,
  queue : String,
  limit~ : Int32,
) -> Array[@spec.Message] raise @spec.Refused {
  let held = self.client.lrange(self.keys.ready(queue), 0, limit - 1) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
  let messages = []
  let mut at = held.length() - 1
  while at >= 0 {
    let text = @utf8.decode_lossy(held[at][:])
    messages.push(@spec.Message::parse(text))
    at = at - 1
  }
  messages
}

///|
pub extend Broker with @spec.Inspector::{queues, peek}
