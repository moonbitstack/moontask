///|
pub fn available_worker_slots(
  running : Int32,
  max_workers : Int32,
) -> Int32 where {
  proof_require: valid_worker_slots(running, max_workers),
  proof_ensure: r => r >= 0 && running + r == max_workers,
} {
  max_workers - running
}

///|
#proof_pure
pub fn can_dispatch(running : Int32, max_workers : Int32) -> Bool {
  running >= 0 && running < max_workers
}

///|
pub fn clamp_backoff_ms(
  delay : Int32,
  max_delay : Int32,
) -> Int32 where {
  proof_require: delay >= 0 && max_delay >= 0,
  proof_ensure: r => r >= 0 && r <= max_delay,
} {
  if delay > max_delay {
    max_delay
  } else {
    delay
  }
}

///|
pub fn zero_running_all_slots(
  max_workers : Int32,
) -> Int32 where {
  proof_require: max_workers >= 0 && max_workers <= 1000000,
  proof_ensure: r => r == max_workers,
} {
  max_workers - 0
}
