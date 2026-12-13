///|
test "moontask Worker resolves @moondi.Key[T] with moontest TestCtx" {
  let k_queue : @moondi.Key[String] = @moondi.key("queue-dsn")
  let m = @moondi.di_module().provide(k_queue, _s => "redis://127.0.0.1:6379")
  let c = @moondi.Container::of([m])
  let ctx = @moontest.TestCtx::new(name="moontask-di", container=c)
  @moontest.expect(ctx[k_queue]).to_eq("redis://127.0.0.1:6379")
  ctx.close()
}
