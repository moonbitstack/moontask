// OpenMetrics / Prometheus exposition (`/metrics`) via `@moonp8s`.

///|
/// Render queue depth, delayed, and unacked gauges in OpenMetrics text format.
pub fn render_metrics(
  queues : ArrayView[@tspec.QueueInfo],
  dead_count~ : Int64 = 0L,
) -> String {
  let reg = @metric.Registry::new() catch { _ => return "" }
  let ready : @metric.Family[@metric.Gauge] = @metric.Family::new(["queue"], fn() {
    @metric.Gauge::new()
  }) catch {
    _ => return ""
  }
  let delayed : @metric.Family[@metric.Gauge] = @metric.Family::new(["queue"], fn() {
    @metric.Gauge::new()
  }) catch {
    _ => return ""
  }
  let unacked : @metric.Family[@metric.Gauge] = @metric.Family::new(["queue"], fn() {
    @metric.Gauge::new()
  }) catch {
    _ => return ""
  }
  let dead = @metric.Gauge::new(initial=dead_count.to_double())
  for q in queues {
    (ready.labels([q.name]) catch { _ => continue }).set(q.ready.to_double())
    (delayed.labels([q.name]) catch { _ => continue }).set(
      q.delayed.to_double(),
    )
    (unacked.labels([q.name]) catch { _ => continue }).set(
      q.unacked.to_double(),
    )
  }
  reg.register("moontask_queue_ready", "Messages waiting in ready queue", ready) catch {
    _ => ()
  }
  reg.register("moontask_queue_delayed", "Messages waiting for eta", delayed) catch {
    _ => ()
  }
  reg.register(
    "moontask_queue_unacked", "Messages currently held by workers", unacked,
  ) catch {
    _ => ()
  }
  reg.register(
    "moontask_dlq_entries", "Entries currently stored in the dead-letter queue",
    dead,
  ) catch {
    _ => ()
  }
  @moonp8s.openmetrics(reg.collect())
}
