// JSON view helpers for the Admin HTTP API.

///|
fn Admin::tasks_json(self : Admin) -> Json {
  let tasks = []
  for name in self.app.task_names() {
    match self.app.policy_of(name) {
      Some(policy) =>
        tasks.push(
          Json::object({
            "name": Json::string(name),
            "queue": Json::string(policy.queue),
            "retries": Json::number(policy.retries.to_double()),
            "timeout": match policy.timeout {
              Some(limit) => Json::number(limit.to_double())
              None => Json::null()
            },
            "acks_late": Json::boolean(policy.acks_late),
            "rate": match policy.rate {
              Some(rate) =>
                Json::object({
                  "count": Json::number(rate.count.to_double()),
                  "per": Json::number(rate.per.to_double()),
                })
              None => Json::null()
            },
          }),
        )
      None => ()
    }
  }
  Json::array(tasks)
}

///|
async fn Admin::queues_json(self : Admin) -> Json raise @tspec.Refused {
  let inspector = match self.inspector {
    Some(inspector) => inspector
    None => return Json::array([])
  }
  let queues = []
  for info in inspector.queues() {
    queues.push(
      Json::object({
        "name": Json::string(info.name),
        "ready": Json::number(info.ready.to_double()),
        "delayed": Json::number(info.delayed.to_double()),
        "unacked": Json::number(info.unacked.to_double()),
      }),
    )
  }
  Json::array(queues)
}

///|
async fn Admin::dlq_json(self : Admin) -> Json raise @tspec.Refused {
  let store = match self.dlq {
    Some(s) => s
    None => return Json::array([])
  }
  let out = []
  for entry in store.dead_list(limit=100) {
    out.push(
      Json::object({
        "id": Json::string(entry.id),
        "queue": Json::string(entry.queue),
        "reason": Json::string(entry.reason),
        "retries": Json::number(entry.retries.to_double()),
        "failed_at": Json::number(entry.failed_at.to_double()),
      }),
    )
  }
  Json::array(out)
}

///|
async fn Admin::result_json(
  self : Admin,
  id : String,
) -> Json raise @tspec.Refused {
  let backend = match self.app.backend_of() {
    Some(backend) => backend
    None => raise @tspec.Refused::Missing(kind="backend")
  }
  match backend.fetch(id) {
    Some(outcome) =>
      Json::object({
        "id": Json::string(id),
        "state": Json::string(outcome.state.code()),
        "result": outcome.result.unwrap_or(Json::null()),
        "error": match outcome.error {
          Some(error) => Json::string(error)
          None => Json::null()
        },
        "retries": Json::number(outcome.retries.to_double()),
        "at": Json::number(outcome.at.to_double()),
      })
    None =>
      Json::object({ "id": Json::string(id), "state": Json::string("PENDING") })
  }
}

///|
async fn Admin::revoke(self : Admin, id : String) -> Unit raise @tspec.Refused {
  let backend = match self.app.backend_of() {
    Some(backend) => backend
    None => raise @tspec.Refused::Missing(kind="backend")
  }
  let outcome : @tspec.Outcome = {
    state: @tspec.Revoked,
    result: None,
    error: None,
    retries: 0,
    at: self.app.now(),
  }
  backend.store(id, outcome)
}
