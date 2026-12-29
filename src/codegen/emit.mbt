// Emitting `Tasks` handle records and `register_tasks` registrations.

///|
priv struct Entry {
  field : String
  register : String
}

///|
fn entry(
  note : @attribute.Attribute,
  spec : @attr.Spec,
  name : String,
  params : Array[@gen.Param],
  returns : String?,
  is_async : Bool,
  file : String,
) -> (String, Entry) raise {
  let where_ = at(note, file)
  let args = spec.bind(note)
  let (plain, context) = match params {
    [.. rest, last] if last.ty is Some(ty) && ty.has_suffix("Context") =>
      (rest.to_owned(), true)
    _ => (params, false)
  }
  let argument = match plain {
    [] => None
    [one] => {
      guard one.name is Some(_) && one.ty is Some(ty) && one.pass is Positional else {
        fail(
          "\{where_}: a task's argument is a plain parameter, decoded from the message",
        )
      }
      Some(ty)
    }
    _ =>
      fail(
        "\{where_}: a task takes one argument, the one JSON value its message carries; put several values in a record",
      )
  }
  let task_name = args.str("name").unwrap_or(name)
  if task_name.is_empty() {
    fail("\{where_}: `name` names the task")
  }
  let a = argument.unwrap_or("Unit")
  let r = returns.unwrap_or("Unit")
  let call = match (argument, context) {
    (Some(_), true) => "\{name}(arg, ctx)"
    (Some(_), false) => "\{name}(arg)"
    (None, true) => "\{name}(ctx)"
    (None, false) => "\{name}()"
  }
  let (arg_name, ctx_name) = (
    if argument is Some(_) {
      "arg"
    } else {
      "_"
    },
    if context {
      "ctx"
    } else {
      "_"
    },
  )
  let params = "(\{arg_name} : \{a}, \{ctx_name} : @moontask.Context)"
  let closure = if is_async {
    "async fn\{params} { \{call} }"
  } else {
    "\{params} => \{call}"
  }
  let register =
    $|\{name}: app.task(
    $|  \{@quote.string(task_name)},
    $|  \{closure}\{policy_of(args, where_)},
    $|),
  (task_name, { field: "\{name} : @moontask.Task[\{a}, \{r}]", register, })
}

///|
pub impl @gen.Generator for Annotated with fn generate(_, decls) {
  let entries = []
  let names : Map[String, String] = Map([])
  let mut all_public = true
  for decl in decls {
    match decl {
      Func(
        owner~,
        name~,
        params~,
        returns~,
        is_async~,
        attrs~,
        public~,
        file~,
        ..
      ) => {
        for attr in @attr.malformed(attrs, "task") {
          fail(
            "\{at(attr, file)}: `\{attr.raw}` does not parse as an annotation",
          )
        }
        let found = @attr.under(attrs, "task")
        guard found is [note, ..] else { continue }
        for attr in found {
          let attr_name = @attr.name_of(attr).unwrap_or("")
          if spec_for(attr_name) is None {
            fail(
              "\{at(attr, file)}: `\{attr.raw}` is not a moontask annotation; a task is declared with `#task.def`, `#task.job`, `#task.workflow`, or `#task.cron`",
            )
          }
        }
        if found.length() > 1 {
          fail("\{at(found[1], file)}: `#task.def` is written twice")
        }
        if owner is Some(_) {
          fail("\{at(note, file)}: `#task.def` goes on a free function")
        }
        let spec = match spec_for(@attr.name_of(note).unwrap_or("")) {
          Some(s) => s
          None => task_spec
        }
        let (task_name, made) = entry(
          note, spec, name, params, returns, is_async, file,
        )
        if names.get(task_name) is Some(other) {
          fail(
            "\{at(note, file)}: the task `\{task_name}` is already `\{other}`",
          )
        }
        names[task_name] = name
        all_public = all_public && public
        entries.push(made)
      }
      Struct(attrs~, file~, ..) | Enum(attrs~, file~, ..) =>
        if @attr.under(attrs, "task") is [first, ..] {
          fail("\{at(first, file)}: `#task.def` goes on a free function")
        }
      Other(..) => ()
    }
  }
  guard entries is [_, ..] else { return @quote.items("").render() }
  let vis = if all_public { "pub " } else { "" }
  let fields = entries.map(e => e.field).join("\n  ")
  let registers = entries.map(e => e.register).join("\n")
  let record =
    $|/// The tasks this package declares with `#task.def`, as typed handles on the app they were
    $|/// registered on.
    $|\{vis}struct Tasks {
    $|  \{fields}
    $|}
  let register =
    $|/// Register every `#task.def` of this package on `app`, under its name and policy, and return the
    $|/// handles. A worker calls it to run the tasks; a producer calls it to send them.
    $|\{vis}fn register_tasks(app : @moontask.App) -> Tasks {
    $|  {
    $|\{registers}
    $|  }
    $|}
  @quote.items(record + "\n\n" + register).render()
}

///|
pub extend Annotated with @gen.Generator::{name, generate}
