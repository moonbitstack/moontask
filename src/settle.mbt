// Settling completed deliveries: recording outcomes, advancing chains, and
// joining chords.

///|
async fn run_within(
  entry : Registered,
  args : Json,
  context : Context,
  timeout : Int64?,
) -> Result[Json, String] {
  match timeout {
    Some(limit) =>
      @async.with_timeout(limit.to_int(), async fn() {
        (entry.run)(args, context)
      }) catch {
        _ => Err("timed out after \{limit} ms")
      }
    None => (entry.run)(args, context)
  }
}

///|
async fn Worker::record(
  self : Worker,
  id : String,
  outcome : @spec.Outcome,
  keep : Bool,
) -> Unit raise @spec.Refused {
  if !keep {
    return
  }
  match self.app.backend {
    Some(backend) => backend.store(id, outcome)
    None => ()
  }
}

///|
async fn Worker::advance_chain(
  self : Worker,
  message : @spec.Message,
  value : Json,
) -> Unit raise @spec.Refused {
  if message.chain.length() == 0 {
    return
  }
  let next = message.chain[0]
  let rest = []
  let mut at = 1
  while at < message.chain.length() {
    rest.push(message.chain[at])
    at = at + 1
  }
  let args = if next.immutable {
    next.args
  } else {
    match next.args {
      Array(declared) => {
        let merged = [value]
        for item in declared {
          merged.push(item)
        }
        Json::array(merged)
      }
      other => Json::array([value, other])
    }
  }
  self.app.broker.publish(next.queue, {
    ..next,
    args,
    single_arg: false,
    chain: rest,
  })
}

///|
async fn Worker::settle_chord(
  self : Worker,
  message : @spec.Message,
  outcome : @spec.Outcome,
) -> Unit raise @spec.Refused {
  let chord = match message.chord {
    Some(chord) => chord
    None => return
  }
  let counter = match self.app.counter {
    Some(counter) => counter
    None => raise @spec.Refused::Missing(kind="counter")
  }
  match counter.settle(chord, message.id, outcome) {
    @spec.ChordState::Waiting(_) => ()
    @spec.ChordState::Settled(values~, failure~) =>
      match failure {
        Some(reason) => {
          let backend = match self.app.backend {
            Some(backend) => backend
            None => raise @spec.Refused::Missing(kind="backend")
          }
          backend.store(
            chord.callback.id,
            @spec.outcome_failed("chord part failed: " + reason, 0, outcome.at),
          )
        }
        None => {
          let callback = {
            ..chord.callback,
            args: Json::array(values),
            single_arg: true,
          }
          self.app.broker.publish(callback.queue, callback)
        }
      }
  }
}
