// The store and the chord counter, in the same keyspace as the queues.

///|
/// The result store and the chord counter of a redis broker.
pub struct Store {
  client : @moonredis.Client
  keys : Keys
}

///|
/// A store over the same connection and prefix as `broker`.
pub fn Store::new(
  conn : &@moonredis.RedisConn,
  prefix~ : String = "moontask",
) -> Store {
  {
    client: @moonredis.Client::new(SerialConn::new(conn)),
    keys: Keys::new(prefix),
  }
}

///|
/// A store beside a broker, sharing its prefix.
pub fn Broker::store(self : Broker) -> Store {
  { client: self.client, keys: self.keys, }
}

///|
pub impl @spec.Backend for Store with fn store(
  self : Store,
  id : String,
  outcome : @spec.Outcome,
) -> Unit raise @spec.Refused {
  let text = if self.keys.is_celery() {
    @moonjson.dumps(outcome.to_celery(id))
  } else {
    @moonjson.dumps(@json.ToJson::to_json(outcome))
  }
  let _ = self.client.set(self.keys.result(id), text, px=86400000L) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
}

///|
pub impl @spec.Backend for Store with fn fetch(self : Store, id : String) -> @spec.Outcome? raise @spec.Refused {
  let value = self.client.get(self.keys.result(id)) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
  match value {
    Some(bytes) => {
      let text = @utf8.decode_lossy(bytes[:])
      if self.keys.is_celery() {
        return Some(
          @spec.Outcome::from_celery(
            @moonjson.loads(text, flavor=@moonjson.commented) catch {
              _ => raise @spec.Refused::Malformed(got=text)
            },
          ),
        )
      }
      let outcome : @spec.Outcome = @json.from_json(
        @moonjson.loads(text, flavor=@moonjson.commented) catch {
          _ => raise @spec.Refused::Malformed(got=text)
        },
      ) catch {
        _ => raise @spec.Refused::Malformed(got=text)
      }
      Some(outcome)
    }
    None => None
  }
}

///|
pub impl @spec.Counter for Store with fn add(
  self : Store,
  key : String,
  delta : Int32,
) -> Int32 raise @spec.Refused {
  if self.keys.is_celery() {
    if delta > 0 {
      let _ = self.client.set(
        @spec.celery_group_key(key, ".s"),
        delta.to_string(),
      ) catch {
        error => raise @spec.Refused::Transport(got=@debug.to_string(error))
      }
      ignore(
        self.client.del([
          @spec.celery_group_key(key, ".j"),
          @spec.celery_group_key(key, ".t"),
        ]) catch {
          error => raise @spec.Refused::Transport(got=@debug.to_string(error))
        },
      )
    }
    return delta
  }
  let next = self.client.incrby(self.keys.chord(key), delta.to_int64()) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
  next.to_int()
}

///|
pub impl @spec.Counter for Store with fn drop(self : Store, key : String) -> Unit raise @spec.Refused {
  let doomed = if self.keys.is_celery() {
    [
      @spec.celery_group_key(key, ".j"),
      @spec.celery_group_key(key, ".t"),
      @spec.celery_group_key(key, ".s"),
    ]
  } else {
    [self.keys.chord(key)]
  }
  let _ = self.client.del(doomed) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
}

///|
pub impl @spec.Counter for Store with fn settle(
  self : Store,
  chord : @spec.Chord,
  id : String,
  outcome : @spec.Outcome,
) -> @spec.ChordState raise @spec.Refused {
  if !self.keys.is_celery() {
    let remaining = self.add(chord.key, -1)
    if remaining > 0 {
      return @spec.ChordState::Waiting(remaining~)
    }
    self.drop(chord.key)
    return self.gather(chord, outcome)
  }
  let entry = Json::array([
    Json::number(1),
    Json::string(id),
    Json::string(outcome.state.code()),
    match outcome.result {
      Some(value) => value
      None => Json::null()
    },
  ])
  let index = chord.index
  let _ = self.client.zadd(@spec.celery_group_key(chord.key, ".j"), [
    (@moonjson.dumps(entry), index.to_double()),
  ]) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
  let ready = self.client.zcount(
    @spec.celery_group_key(chord.key, ".j"),
    "-inf",
    "+inf",
  ) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
  let total = match self.chord_size(chord) {
    Some(total) => total
    None => chord.total.to_int64()
  }
  if ready < total {
    return @spec.ChordState::Waiting(remaining=(total - ready).to_int())
  }
  let entries = self.client.zrange(
    @spec.celery_group_key(chord.key, ".j"),
    0,
    -1,
  ) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
  self.drop(chord.key)
  let values = []
  let mut failure = None
  for text in entries {
    let decoded = @moonjson.loads(text, flavor=@moonjson.commented) catch {
      _ => Json::null()
    }
    let parts = match decoded {
      Array(parts) => parts
      _ => []
    }
    let state = match parts.length() > 2 {
      true =>
        match parts[2] {
          String(state) => state
          _ => ""
        }
      false => ""
    }
    if state == "SUCCESS" {
      values.push(
        match parts.length() > 3 {
          true => parts[3]
          false => Json::null()
        },
      )
    } else if failure is None {
      failure = Some(if state == "" { "part did not finish" } else { state })
    }
  }
  @spec.ChordState::Settled(values~, failure~)
}

///|
async fn Store::chord_size(
  self : Store,
  chord : @spec.Chord,
) -> Int64? raise @spec.Refused {
  let held = self.client.get(@spec.celery_group_key(chord.key, ".s")) catch {
    error => raise @spec.Refused::Transport(got=@debug.to_string(error))
  }
  match held {
    Some(bytes) => {
      let text = @utf8.decode_lossy(bytes[:])
      let size = @string.parse_int64(text[:]) catch { _ => return None }
      Some(size)
    }
    None => None
  }
}

///|
async fn Store::gather(
  self : Store,
  chord : @spec.Chord,
  outcome : @spec.Outcome,
) -> @spec.ChordState raise @spec.Refused {
  let values = []
  let mut failure = None
  for part in chord.ids {
    match self.fetch(part) {
      Some(done) =>
        match done.state {
          @spec.Succeeded => values.push(done.result.unwrap_or(Json::null()))
          @spec.Failed =>
            if failure is None {
              failure = Some(done.error.unwrap_or("failed"))
            }
          _ => if failure is None { failure = Some("part did not finish") }
        }
      None => if failure is None { failure = Some("part did not finish") }
    }
  }
  if failure is None {
    match outcome.state {
      @spec.Failed => failure = Some(outcome.error.unwrap_or("failed"))
      @spec.Revoked => failure = Some("part did not finish")
      _ => ()
    }
  }
  @spec.ChordState::Settled(values~, failure~)
}

///|
pub extend Store with @spec.Backend::{store, fetch}

///|
pub extend Store with @spec.Counter::{add, drop, settle}
