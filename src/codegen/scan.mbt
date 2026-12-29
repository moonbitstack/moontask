// Scanning and validating `#task.{def,job,workflow,cron}` annotations.

///|
/// Generator behind `#task.{def,job,workflow,cron}` annotations.
pub struct Annotated {}

///|
pub fn Annotated::new() -> Annotated {
  Annotated::{ }
}

///|
pub impl @gen.Generator for Annotated with fn name(_) {
  "moontask tasks"
}

///|
let task_spec : @attr.Spec = @attr.Spec::new("task.def")
  .optional("name", Str)
  .optional("queue", Str)
  .optional("retries", Str)
  .optional("timeout", Str)
  .optional("acks_late", Bool)
  .optional("ignore_result", Bool)

///|
let job_spec : @attr.Spec = @attr.Spec::new("task.job")
  .optional("name", Str)
  .optional("queue", Str)
  .optional("retries", Str)
  .optional("timeout", Str)
  .optional("acks_late", Bool)
  .optional("ignore_result", Bool)

///|
let workflow_spec : @attr.Spec = @attr.Spec::new("task.workflow")
  .optional("name", Str)
  .optional("queue", Str)
  .optional("retries", Str)
  .optional("timeout", Str)
  .optional("acks_late", Bool)
  .optional("ignore_result", Bool)

///|
let cron_spec : @attr.Spec = @attr.Spec::new("task.cron")
  .optional("name", Str)
  .optional("expr", Str)
  .optional("overlap", Str)
  .optional("queue", Str)
  .optional("retries", Str)
  .optional("timeout", Str)
  .optional("acks_late", Bool)
  .optional("ignore_result", Bool)

///|
fn spec_for(attr_name : String) -> @attr.Spec? {
  match attr_name {
    "task.def" => Some(task_spec)
    "task.job" => Some(job_spec)
    "task.workflow" => Some(workflow_spec)
    "task.cron" => Some(cron_spec)
    _ => None
  }
}

///|
fn at(attr : @attribute.Attribute, file : String) -> String {
  "\{file}:\{attr.loc.start.lnum}:\{attr.loc.start.column()}"
}

///|
fn millis(text : String, where_ : String) -> Int64 raise {
  let (digits, scale) = if text.has_suffix("ms") {
    (text.exact_view(end=text.length() - 2), 1L)
  } else if text.has_suffix("s") {
    (text.exact_view(end=text.length() - 1), 1000L)
  } else if text.has_suffix("m") {
    (text.exact_view(end=text.length() - 1), 60000L)
  } else if text.has_suffix("h") {
    (text.exact_view(end=text.length() - 1), 3600000L)
  } else {
    fail(
      "\{where_}: `\{text}` is not a duration: write `250ms`, `30s`, `5m` or `1h`",
    )
  }
  let number = @string.parse_int64(digits.to_owned()) catch {
    _ => fail("\{where_}: `\{text}` is not a duration")
  }
  if number <= 0L {
    fail("\{where_}: `\{text}` is not a positive duration")
  }
  number * scale
}

///|
fn policy_of(args : @attr.Args, where_ : String) -> String raise {
  let fields = []
  if args.str("queue") is Some(queue) {
    if queue.is_empty() {
      fail("\{where_}: `queue` names a queue")
    }
    fields.push("queue: \{@quote.string(queue)}")
  }
  if args.str("retries") is Some(retries) {
    guard retries is [_, ..] && retries.iter().all(c => c is ('0'..<='9')) else {
      fail("\{where_}: `retries` is a count, not `\{retries}`")
    }
    fields.push("retries: \{retries}")
  }
  if args.str("timeout") is Some(text) {
    fields.push("timeout: Some(\{millis(text, where_)}L)")
  }
  if args.bool("acks_late") is Some(late) {
    fields.push("acks_late: \{late}")
  }
  if args.bool("ignore_result") is Some(ignore) {
    fields.push("ignore_result: \{ignore}")
  }
  if fields.is_empty() {
    ""
  } else {
    ", policy=@moontask.Policy::{ ..@moontask.policy, \{fields.join(", ")} }"
  }
}
