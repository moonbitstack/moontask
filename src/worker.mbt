// The worker: the loop that takes messages off a broker and runs them.

///|
/// The object that runs tasks.
pub struct Worker {
  app : App
  queues : Array[String]
  concurrency : Int32
  prefetch : Int32
  limiters : Map[String, RateWindow]
  bulkhead : Bulkhead
  consumers : Array[@async.Task[Unit]]
  mut inflight : Int32
  mut stopping : Bool
  done : @async.CondVar
  mut failure : Error?
  mut di_container : @moondi.Container?
  mut dead_letter : &@spec.DeadLetterStore?
  fences : FenceGuard
}

///|
fn Worker::new(
  app : App,
  queues : Array[String],
  concurrency : Int32,
  prefetch : Int32,
) -> Worker {
  {
    app,
    queues,
    concurrency,
    prefetch,
    limiters: Map([]),
    bulkhead: Bulkhead::new(default_limit=concurrency),
    consumers: [],
    inflight: 0,
    stopping: false,
    done: @async.CondVar::Cond(),
    failure: None,
    di_container: None,
    dead_letter: None,
    fences: FenceGuard::new(),
  }
}

///|
pub fn Worker::with_container(
  self : Worker,
  container : @moondi.Container,
) -> Worker {
  self.di_container = Some(container)
  self
}

///|
/// Attach a dead-letter store that captures tasks exhausting retries.
pub fn Worker::with_dead_letter(
  self : Worker,
  store : &@spec.DeadLetterStore,
) -> Worker {
  self.dead_letter = Some(store)
  self
}

///|
/// Expose this worker's per-queue `@moonward.Limiter` bulkhead.
pub fn Worker::bulkhead(self : Worker) -> Bulkhead {
  self.bulkhead
}

///|
/// Expose this worker's monotonic fencing-token guard.
pub fn Worker::fences(self : Worker) -> FenceGuard {
  self.fences
}

///|
pub fn Worker::di_container(self : Worker) -> @moondi.Container? {
  self.di_container
}

///|
pub fn Worker::open_di_scope(self : Worker) -> @moondi.Scope? {
  match self.di_container {
    Some(c) => Some(c.open_scope())
    None => None
  }
}

///|
/// The queues this worker takes from.
pub fn Worker::queues(self : Worker) -> Array[String] {
  self.queues
}

///|
/// The most messages this worker holds unsettled at once.
pub fn Worker::prefetch(self : Worker) -> Int32 {
  self.prefetch
}

///|
/// Whether `stop` has been called.
pub fn Worker::is_stopping(self : Worker) -> Bool {
  self.stopping
}

///|
/// Run until `stop` is called.
pub async fn Worker::run(self : Worker) -> Unit {
  self.stopping = false
  self.inflight = 0
  @async.with_task_group(async fn(group) {
    let mut started = 0
    while started < self.concurrency {
      let consumer = group.spawn(
        async fn() {
          ignore(
            @async.handle_cancellation(async fn() { self.consume() }) catch {
              error => {
                self.failure = Some(error)
                None
              }
            },
          )
        },
        no_wait=true,
      )
      self.consumers.push(consumer)
      started = started + 1
    }
    self.done.wait()
  })
  self.consumers.clear()
  match self.failure {
    Some(error) => raise error
    None => ()
  }
}

///|
/// Stop taking new work, wait up to `grace` milliseconds, then cancel the rest.
pub async fn Worker::stop(self : Worker, grace~ : Int64 = 30000L) -> Unit {
  if self.stopping {
    self.done.broadcast()
    return
  }
  self.stopping = true
  let deadline = @async.now() + grace
  while self.inflight > 0 && @async.now() < deadline {
    @wait.nap(2)
  }
  for consumer in self.consumers {
    consumer.cancel()
  }
  self.done.broadcast()
}

///|
async fn Worker::consume(self : Worker) -> Unit {
  while !self.stopping {
    let delivery = self.app.broker.consume(self.queues, prefetch=self.prefetch)
    self.inflight = self.inflight + 1
    self.handle(delivery)
    self.inflight = self.inflight - 1
  }
}

///|
async fn Worker::handle(self : Worker, delivery : @spec.Delivery) -> Unit {
  let message = delivery.message
  let app = self.app
  let now = app.now()
  let entry = match app.tasks.get(message.name) {
    Some(entry) => entry
    None => {
      self.record(
        message.id,
        @spec.outcome_failed(
          "no task registered as " + message.name,
          message.retries,
          now,
        ),
        true,
      )
      app.broker.reject(delivery, requeue=false)
      return
    }
  }
  if message.is_expired(now) {
    self.record(
      message.id,
      @spec.Outcome::{
        state: @spec.Revoked,
        result: None,
        error: Some("expired before it was run"),
        retries: message.retries,
        at: now,
      },
      true,
    )
    app.broker.ack(delivery)
    return
  }
  let already_revoked = match app.backend {
    Some(backend) =>
      match backend.fetch(message.id) {
        Some(outcome) => outcome.state == @spec.Revoked
        None => false
      }
    None => false
  }
  if already_revoked {
    app.broker.ack(delivery)
    return
  }
  let policy = entry.policy
  if !policy.acks_late {
    app.broker.ack(delivery)
  }
  self.wait_for_rate(message.name, policy.rate)
  let epoch = self.fences.next_epoch(message.id)
  let context : Context = {
    id: message.id,
    name: message.name,
    queue: delivery.queue,
    retries: message.retries,
    attempt: message.retries + 1,
    last: message.retries + 1 > policy.retries,
    now,
  }
  let result = @async.with_task_group(async fn(group) {
    let body = group.spawn(
      async fn() { run_within(entry, message.args, context, policy.timeout) },
      no_wait=true,
    )
    app.running[message.id] = body
    let settled : Result[Json, String]? = @async.handle_cancellation(async fn() {
      body.wait()
    }) catch {
      _ => None
    }
    app.running.remove(message.id)
    settled
  })
  let at = app.now()
  let keep = !policy.ignore_result
  if !self.fences.accept(message.id, epoch) {
    if policy.acks_late {
      app.broker.ack(delivery)
    }
    return
  }
  match result {
    None => {
      let outcome : @spec.Outcome = {
        state: @spec.Revoked,
        result: None,
        error: Some("terminated while running"),
        retries: message.retries,
        at,
      }
      self.record(message.id, outcome, keep)
      self.settle_chord(message, outcome)
    }
    Some(Ok(value)) => {
      let outcome : @spec.Outcome = {
        state: @spec.Succeeded,
        result: Some(value),
        error: None,
        retries: message.retries,
        at,
      }
      self.record(message.id, outcome, keep)
      self.advance_chain(message, value)
      self.settle_chord(message, outcome)
    }
    Some(Err(reason)) =>
      if message.retries < policy.retries {
        let attempt = message.retries + 1
        let retry = {
          ..message,
          retries: attempt,
          eta: Some(at + policy.backoff_delay(attempt + 1, message.id)),
        }
        self.record(
          message.id,
          @spec.Outcome::{
            state: @spec.Retrying,
            result: None,
            error: Some(reason),
            retries: attempt,
            at,
          },
          keep,
        )
        app.broker.publish(retry.queue, retry)
      } else {
        let outcome = @spec.outcome_failed(reason, message.retries, at)
        self.record(message.id, outcome, keep)
        match self.dead_letter {
          Some(dlq) => dlq.dead_put(@spec.DeadLetter::new(message, reason, at))
          None => ()
        }
        self.settle_chord(message, outcome)
      }
  }
  if policy.acks_late {
    app.broker.ack(delivery)
  }
}
