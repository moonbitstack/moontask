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

///|
#proof_pure
pub fn fencing_accepts(epoch : Int32, current : Int32) -> Bool {
  epoch > 0 && epoch >= current
}

///|
pub fn next_epoch_strict(
  current : Int32,
) -> Int32 where {
  proof_require: current >= 0 && current < 1000000000,
  proof_ensure: r => r > current && r >= 1,
} {
  current + 1
}

///|
#proof_pure
pub fn dedup_conflict(now : Int32, expires_at : Int32) -> Bool {
  now < expires_at
}

///|
pub fn overlap_should_fire(
  policy_code : Int32,
  prior_active : Bool,
) -> Bool where {
  proof_require: policy_code >= 0 && policy_code <= 3,
  proof_ensure: r => {
    if policy_code == 0 {
      r == true
    } else if policy_code == 1 && prior_active {
      r == false
    } else {
      true
    }
  },
} {
  if policy_code == 0 || policy_code == 2 {
    true
  } else if policy_code == 1 || policy_code == 3 {
    !prior_active
  } else {
    false
  }
}

///|
pub fn overlap_should_buffer(
  policy_code : Int32,
  prior_active : Bool,
) -> Bool where {
  proof_require: policy_code >= 0 && policy_code <= 3,
  proof_ensure: r => {
    if policy_code == 3 && prior_active {
      r == true
    } else {
      r == false
    }
  },
} {
  policy_code == 3 && prior_active
}

///|
pub fn saga_compensated_remaining(
  completed : Int32,
  compensated : Int32,
) -> Int32 where {
  proof_require: completed >= 0 && compensated >= 0 && compensated <= completed,
  proof_ensure: r => r >= 0 && r + compensated == completed,
} {
  completed - compensated
}

///|
pub fn retry_budget_step(
  remaining : Int32,
) -> Int32 where {
  proof_require: remaining >= 1 && remaining <= 10000,
  proof_ensure: r => r >= 0 && r < remaining,
} {
  remaining - 1
}

///|
pub fn is_terminal_retry(
  retries : Int32,
  max_retries : Int32,
) -> Bool where {
  proof_require: retries >= 0 && max_retries >= 0,
  proof_ensure: r => r == (retries >= max_retries),
} {
  retries >= max_retries
}

///|
#proof_pure
pub fn lease_is_active(now : Int32, expires_at : Int32) -> Bool {
  now < expires_at
}

///|
#proof_pure
pub fn outbox_conserved(pending : Int32, sent : Int32, total : Int32) -> Bool {
  pending >= 0 && sent >= 0 && pending + sent == total
}

///|
pub fn fencing_rejects_stale(
  epoch : Int32,
  current : Int32,
) -> Bool where {
  proof_require: current >= 0,
  proof_ensure: r => {
    if epoch <= 0 || epoch < current {
      r == false
    } else {
      r == true
    }
  },
} {
  epoch > 0 && epoch >= current
}

///|
pub fn lease_allows_takeover(
  same_owner : Bool,
  now : Int32,
  expires_at : Int32,
) -> Bool where {
  proof_require: now >= 0 && expires_at >= 0,
  proof_ensure: r => {
    if !same_owner && lease_is_active(now, expires_at) {
      r == false
    } else {
      r == true
    }
  },
} {
  same_owner || !lease_is_active(now, expires_at)
}

///|
pub fn outbox_pending_after_flush(
  pending : Int32,
  sent : Int32,
  total : Int32,
  batch : Int32,
) -> Int32 where {
  proof_require: pending >= 0 &&
  sent >= 0 &&
  pending + sent == total &&
  batch >= 0 &&
  batch <= pending &&
  total <= 1000000000,
  proof_ensure: r => r >= 0 && r + sent + batch == total,
} {
  pending - batch
}

///|
pub fn dedup_claim_accepts(
  now : Int32,
  expires_at : Int32,
) -> Bool where {
  proof_require: now >= 0 && expires_at >= 0,
  proof_ensure: r => r == !dedup_conflict(now, expires_at),
} {
  !dedup_conflict(now, expires_at)
}

///|
pub fn retry_next_state(
  retries : Int32,
  max_retries : Int32,
  refused : Bool,
) -> Int32 where {
  proof_require: retries >= 0 && max_retries >= 0,
  proof_ensure: r => {
    if refused || retries >= max_retries {
      r == 2
    } else {
      r == 1
    }
  },
} {
  if refused || retries >= max_retries {
    2
  } else {
    1
  }
}

///|
pub fn saga_compensate_step(
  completed : Int32,
  compensated : Int32,
) -> Int32 where {
  proof_require: completed >= 1 &&
  completed <= 10000 &&
  compensated >= 0 &&
  compensated < completed,
  proof_ensure: r => {
    r == compensated + 1 &&
    r <= completed &&
    completed - r < completed - compensated
  },
} {
  compensated + 1
}
