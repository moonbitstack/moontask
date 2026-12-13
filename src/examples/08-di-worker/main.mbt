///|
fn main {
  let queue_key : @moondi.Key[String] = @moondi.key("task.queue")
  let policy_key : @moondi.Key[@moontask.Policy] = @moondi.key("task.policy")
  let mod_ = @moondi.di_module()
    .provide(queue_key, _ => @moontask.chunk_name)
    .provide(policy_key, _ => @moontask.policy)
  let container = @moondi.Container::of([mod_])
  container.run(scope => {
    let q = scope[queue_key]
    let p = scope[policy_key]
    ignore(p)
    println("moontask 08-di-worker: queue=\{q}")
  })
}
