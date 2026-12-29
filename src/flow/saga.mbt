// Saga distributed transaction pattern: reverse-topological compensation
// when a downstream step fails permanently.

///|
/// One forward/compensate pair inside a `Saga`.
pub struct SagaStep {
  id : String
  forward : async () -> Result[Json, String]
  compensate : async (Json) -> Unit
}

///|
/// Create a Saga step with forward action and optional compensating action.
pub fn SagaStep::new(
  id : String,
  forward : async () -> Result[Json, String],
  compensate~ : async (Json) -> Unit = fn(_) { () },
) -> SagaStep {
  { id, forward, compensate, }
}

///|
/// Audit outcome of executing a `Saga`.
#derive(Eq, Debug)
pub(all) enum SagaOutcome {
  /// Every step completed forward cleanly.
  Committed(results~ : Map[String, Json])
  /// A step failed and all prior completed steps were compensated in reverse order.
  Compensated(
    failed_step~ : String,
    error~ : String,
    compensated~ : Array[String],
  )
}

///|
pub extend SagaOutcome with Eq::{equal, not_equal}

///|
pub extend SagaOutcome with Debug::{to_repr}

///|
/// Execute `steps` sequentially; on first failure, compensate every previously
/// succeeded step in strict reverse topological order.
pub async fn run_saga(steps : ArrayView[SagaStep]) -> SagaOutcome {
  let completed : Array[(String, Json, async (Json) -> Unit)] = []
  let results : Map[String, Json] = Map([])
  for step in steps {
    match (step.forward)() {
      Ok(value) => {
        results[step.id] = value
        completed.push((step.id, value, step.compensate))
      }
      Err(error) => {
        let compensated : Array[String] = []
        let mut idx = completed.length() - 1
        while idx >= 0 {
          let (cid, val, undo) = completed[idx]
          undo(val)
          compensated.push(cid)
          idx = idx - 1
        }
        return SagaOutcome::Compensated(
          failed_step=step.id,
          error~,
          compensated~,
        )
      }
    }
  }
  SagaOutcome::Committed(results~)
}
