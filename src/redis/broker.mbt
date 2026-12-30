// The broker: publish, claim, settle, and hand a dead consumer's work back.

///|
/// A queue on redis, and the result store beside it.
pub struct Broker {
  client : @moonredis.Client
  clock : () -> Int64
  keys : Keys
  consumer : String
  lease : Int64
  visibility : Int64
  mut seq : Int64
}

///|
/// A broker over `conn`, with `clock` as its only source of time.
pub fn Broker::new(
  conn : &@moonredis.RedisConn,
  clock~ : () -> Int64,
  prefix~ : String = "moontask",
  consumer~ : String = "worker",
  lease~ : Int64 = 30000L,
  visibility~ : Int64 = 3600000L,
) -> Broker {
  {
    client: @moonredis.Client::new(SerialConn::new(conn)),
    clock,
    keys: Keys::new(prefix),
    consumer: "\{consumer}-\{clock()}",
    lease,
    visibility,
    seq: 0L,
  }
}

///|
/// A broker that shares its queue with a Celery worker.
pub fn Broker::celery(
  conn : &@moonredis.RedisConn,
  clock~ : () -> Int64,
  consumer~ : String = "worker",
  visibility~ : Int64 = 3600000L,
) -> Broker {
  {
    client: @moonredis.Client::new(SerialConn::new(conn)),
    clock,
    keys: Keys::celery(),
    consumer: "\{consumer}-\{clock()}",
    lease: 30000L,
    visibility,
    seq: 0L,
  }
}

///|
pub fn Broker::consumer(self : Broker) -> String {
  self.consumer
}

///|
pub fn Broker::visibility(self : Broker) -> Int64 {
  self.visibility
}

///|
fn refused(error : @moonredis.RedisError) -> @spec.Refused {
  @spec.Refused::Transport(got=@debug.to_string(error))
}

///|
fn Broker::next_tag(self : Broker) -> String {
  self.seq = self.seq + 1L
  "\{self.consumer}:\{(self.clock)()}:\{self.seq}"
}

///|
fn seconds_of(milliseconds : Int64) -> Double {
  milliseconds.to_double() / 1000.0
}

///|
pub impl @spec.Broker for Broker with fn publish(
  self : Broker,
  queue : String,
  message : @spec.Message,
) -> Unit raise @spec.Refused {
  let payload = if self.keys.is_celery() {
    @moonjson.dumps(message.to_celery())
  } else {
    message.text()
  }
  let now = (self.clock)()
  let _ = self.client.sadd(self.keys.known(), [queue]) catch {
    error => raise refused(error)
  }
  let future = match message.eta {
    Some(eta) => eta > now
    None => false
  }
  if future && !self.keys.is_celery() {
    let eta = message.eta.unwrap_or(now).to_double()
    let _ = self.client.zadd(self.keys.delayed(queue), [(payload, eta)]) catch {
      error => raise refused(error)
    }
    return
  }
  let _ = self.client.lpush(self.keys.ready_pri(queue, message.priority), [
    payload,
  ]) catch {
    error => raise refused(error)
  }
}

///|
async fn Broker::promote(
  self : Broker,
  queue : String,
) -> Unit raise @spec.Refused {
  let now = (self.clock)().to_double()
  let due = self.client.zrangebyscore_scores(
    self.keys.delayed(queue),
    "-inf",
    now.to_string(),
    count=64,
  ) catch {
    error => raise refused(error)
  }
  for entry in due {
    let payload = entry.0
    let members : Array[String] = [payload]
    let claimed = self.client.zrem(self.keys.delayed(queue), members) catch {
      error => raise refused(error)
    }
    if claimed == 1L {
      let target = if self.keys.is_celery() {
        let decoded = @moonjson.loads(payload, flavor=@moonjson.commented) catch {
          _ => Json::null()
        }
        let priority = match decoded {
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
        self.keys.ready_pri(queue, priority)
      } else {
        self.keys.ready(queue)
      }
      let _ = self.client.lpush(target, members) catch {
        error => raise refused(error)
      }
    }
  }
}

///|
async fn Broker::heartbeat(self : Broker) -> Unit raise @spec.Refused {
  let _ = self.client.set(self.keys.lease(self.consumer), "1", px=self.lease) catch {
    error => raise refused(error)
  }
}

///|
pub impl @spec.Broker for Broker with fn consume(
  self : Broker,
  queues : ArrayView[String],
  prefetch~ : Int32,
) -> @spec.Delivery raise @spec.Refused {
  self.heartbeat()
  while true {
    for queue in queues {
      self.promote(queue)
    }
    if self.keys.is_celery() {
      match self.claim_celery(queues) {
        Some(delivery) => return delivery
        None => ()
      }
    } else {
      match self.claim_own(queues, prefetch~) {
        Some(delivery) => return delivery
        None => ()
      }
    }
    @wait.nap(5)
  } nobreak {
    raise @spec.Refused::Missing(kind="broker")
  }
}

///|
async fn Broker::claim_own(
  self : Broker,
  queues : ArrayView[String],
  prefetch~ : Int32,
) -> @spec.Delivery? raise @spec.Refused {
  for queue in queues {
    let inflight = self.keys.inflight(self.consumer, queue)
    if prefetch > 0 {
      let held = self.client.llen(inflight) catch {
        error => raise refused(error)
      }
      if held >= prefetch.to_int64() {
        continue
      }
    }
    let payload = self.client.rpoplpush(self.keys.ready(queue), inflight) catch {
      error => raise refused(error)
    }
    match payload {
      Some(payload) => {
        let text = @utf8.decode_lossy(payload[:])
        let parsed : Result[@spec.Message, @spec.Refused] = Ok(
          @spec.Message::parse(text),
        ) catch {
          error => Err(error)
        }
        let message = match parsed {
          Ok(message) => message
          Err(error) => {
            self.unclaim(queue, text)
            raise error
          }
        }
        return Some({ message, queue, receipt: text, })
      }
      None => ()
    }
  }
  None
}

///|
async fn Broker::claim_celery(
  self : Broker,
  queues : ArrayView[String],
) -> @spec.Delivery? raise @spec.Refused {
  let now = (self.clock)()
  for queue in queues {
    for step in priority_steps() {
      let payload = self.client.rpop(self.keys.ready_pri(queue, step)) catch {
        error => raise refused(error)
      }
      let bytes = match payload {
        Some(bytes) => bytes
        None => continue
      }
      let text = @utf8.decode_lossy(bytes[:])
      let decoded = @moonjson.loads(text, flavor=@moonjson.commented) catch {
        _ => {
          self.unclaim(queue, text)
          raise @spec.Refused::Malformed(got=text)
        }
      }
      let parsed : Result[@spec.Message, @spec.Refused] = Ok(
        @spec.Message::from_celery(decoded, queue~),
      ) catch {
        error => Err(error)
      }
      let message = match parsed {
        Ok(message) => message
        Err(error) => {
          self.unclaim(queue, text)
          raise error
        }
      }
      if !message.is_due(now) {
        let eta = message.eta.unwrap_or(now).to_double()
        let _ = self.client.zadd(self.keys.delayed(queue), [(text, eta)]) catch {
          error => raise refused(error)
        }
        continue
      }
      let tag = self.next_tag()
      let reservation = Json::array([
        decoded,
        Json::string(""),
        Json::string(queue),
      ])
      let _ = self.client.hset(unacked(), [(tag, @moonjson.dumps(reservation))]) catch {
        error => raise refused(error)
      }
      let _ = self.client.zadd(unacked_index(), [(tag, seconds_of(now))]) catch {
        error => raise refused(error)
      }
      return Some({ message, queue, receipt: tag, })
    }
  }
  None
}

///|
async fn Broker::unclaim(
  self : Broker,
  queue : String,
  text : String,
) -> Unit raise @spec.Refused {
  let _ = self.client.lpush(self.keys.ready(queue), [text]) catch {
    error => raise refused(error)
  }
}

///|
pub impl @spec.Broker for Broker with fn ack(
  self : Broker,
  delivery : @spec.Delivery,
) -> Unit raise @spec.Refused {
  if self.keys.is_celery() {
    self.forget(delivery.receipt)
    return
  }
  let _ = self.client.lrem(
    self.keys.inflight(self.consumer, delivery.queue),
    1,
    delivery.receipt,
  ) catch {
    error => raise refused(error)
  }
}

///|
async fn Broker::forget(
  self : Broker,
  tag : String,
) -> Unit raise @spec.Refused {
  let _ = self.client.hdel(unacked(), [tag]) catch {
    error => raise refused(error)
  }
  let _ = self.client.zrem(unacked_index(), [tag]) catch {
    error => raise refused(error)
  }
}

///|
pub impl @spec.Broker for Broker with fn reject(
  self : Broker,
  delivery : @spec.Delivery,
  requeue~ : Bool,
) -> Unit raise @spec.Refused {
  if self.keys.is_celery() {
    self.forget(delivery.receipt)
  } else {
    let _ = self.client.lrem(
      self.keys.inflight(self.consumer, delivery.queue),
      1,
      delivery.receipt,
    ) catch {
      error => raise refused(error)
    }
  }
  if requeue {
    self.publish(delivery.queue, delivery.message)
  }
}

///|
pub extend Broker with @spec.Broker::{publish, consume, ack, reject}
