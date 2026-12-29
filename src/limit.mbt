// Per-worker rate limiter and per-queue `@moonward.Limiter` bulkhead isolation.

///|
/// Sliding window token bucket per task name inside one worker.
struct RateWindow {
  mut tokens : Int32
  mut reset : Int64
}

///|
/// Per-queue bulkhead backed by `@moonward.Limiter`.
pub struct Bulkhead {
  limiters : Map[String, @moonward.Limiter]
  default_limit : Int32
}

///|
/// Create a bulkhead where each queue gets its own independent concurrency limiter.
pub fn Bulkhead::new(default_limit~ : Int32 = 4) -> Bulkhead {
  { limiters: Map([]), default_limit, }
}

///|
/// Obtain or initialize the `@moonward.Limiter` for `queue`.
fn Bulkhead::limiter_for(self : Bulkhead, queue : String) -> @moonward.Limiter {
  match self.limiters.get(queue) {
    Some(l) => l
    None => {
      let lim = @moonward.Limiter::new(
        rule=@moonward.Rule::Fixed(self.default_limit),
      )
      self.limiters[queue] = lim
      lim
    }
  }
}

///|
/// Try to acquire a bulkhead slot for `queue` at timestamp `now`.
pub fn Bulkhead::try_acquire(
  self : Bulkhead,
  queue : String,
  now : Int64,
) -> @moonward.Lease? {
  self.limiter_for(queue).acquire(now)
}

///|
/// Current in-flight count on `queue`.
pub fn Bulkhead::flying(self : Bulkhead, queue : String) -> Int32 {
  self.limiter_for(queue).flying()
}

///|
/// Hold a task to its rate, waiting in this worker until a token is free.
async fn Worker::wait_for_rate(
  self : Worker,
  name : String,
  rate : Rate?,
) -> Unit {
  let rate = match rate {
    Some(rate) => rate
    None => return
  }
  while true {
    let limiter = match self.limiters.get(name) {
      Some(limiter) => limiter
      None => {
        let limiter : RateWindow = {
          tokens: rate.count,
          reset: self.app.now() + rate.per,
        }
        self.limiters[name] = limiter
        limiter
      }
    }
    let now = self.app.now()
    if now >= limiter.reset {
      limiter.tokens = rate.count
      limiter.reset = now + rate.per
    }
    if limiter.tokens > 0 {
      limiter.tokens = limiter.tokens - 1
      return
    }
    let wait = limiter.reset - now
    @wait.nap(if wait > 5L { 5 } else if wait > 0L { wait.to_int() } else { 1 })
  }
}
