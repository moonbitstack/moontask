// Three-layer policy configuration merged via `@moonknob.Merge`:
// Preset < TaskConfig < Flat.

///|
/// Sparse override layer for a task `Policy`.
#derive(Eq, Debug)
pub(all) struct TaskConfig {
  queue : String?
  retries : Int32?
  backoff : Backoff?
  timeout : Int64??
  acks_late : Bool?
  ignore_result : Bool?
  rate : Rate??
}

///|
pub extend TaskConfig with Eq::{equal, not_equal}

///|
pub extend TaskConfig with Debug::{to_repr}

///|
/// Empty configuration layer that leaves every preset field untouched.
pub fn TaskConfig::new(
  queue? : String,
  retries? : Int32,
  backoff? : Backoff,
  timeout? : Int64?,
  acks_late? : Bool,
  ignore_result? : Bool,
  rate? : Rate?,
) -> TaskConfig {
  { queue, retries, backoff, timeout, acks_late, ignore_result, rate, }
}

///|
/// Merge `preset < config < flat` using `@moonknob.Merge`.
#callsite(autofill(loc))
pub fn Policy::resolve(
  preset~ : Policy = policy,
  config? : TaskConfig,
  queue? : String,
  retries? : Int32,
  backoff? : Backoff,
  timeout? : Int64?,
  acks_late? : Bool,
  ignore_result? : Bool,
  rate? : Rate?,
  wins~ : @moonknob.Wins = @moonknob.Wins::Extra,
  clash~ : @moonknob.OnClash[Policy] = @moonknob.OnClash::Ignore,
  loc~ : SourceLoc,
) -> Policy {
  let merge = @moonknob.Merge::new(wins)
  let base_cfg : Policy = match config {
    None => preset
    Some(c) =>
      {
        queue: merge.pick("queue", preset.queue, c.queue),
        retries: merge.pick("retries", preset.retries, c.retries),
        backoff: merge.pick("backoff", preset.backoff, c.backoff),
        timeout: merge.pick("timeout", preset.timeout, c.timeout),
        acks_late: merge.pick("acks_late", preset.acks_late, c.acks_late),
        ignore_result: merge.pick(
          "ignore_result",
          preset.ignore_result,
          c.ignore_result,
        ),
        rate: merge.pick("rate", preset.rate, c.rate),
      }
  }
  let merged : Policy = {
    queue: merge.pick("queue", base_cfg.queue, queue),
    retries: merge.pick("retries", base_cfg.retries, retries),
    backoff: merge.pick("backoff", base_cfg.backoff, backoff),
    timeout: merge.pick("timeout", base_cfg.timeout, timeout),
    acks_late: merge.pick("acks_late", base_cfg.acks_late, acks_late),
    ignore_result: merge.pick(
      "ignore_result",
      base_cfg.ignore_result,
      ignore_result,
    ),
    rate: merge.pick("rate", base_cfg.rate, rate),
  }
  merge.settle(clash, preset, merged, "Policy::resolve", loc~)
}
