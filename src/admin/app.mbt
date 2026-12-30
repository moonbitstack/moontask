// The management application: routes, requests and the events it sends back.

///|
/// A management interface over one app.
pub struct Admin {
  app : @moontask.App
  inspector : &@tspec.Inspector?
  dlq : &@tspec.DeadLetterStore?
  frames : Int32
  interval : Int64
}

///|
pub fn Admin::new(
  app : @moontask.App,
  inspector? : &@tspec.Inspector,
  dlq? : &@tspec.DeadLetterStore,
  frames~ : Int32 = 0,
  interval~ : Int64 = 1000L,
) -> Admin {
  { app, inspector, dlq, frames, interval, }
}

///|
/// The application, as one ASGI callable.
pub fn Admin::to_asgi(self : Admin) -> @moonasgi.AsgiApp {
  async fn(scope, receive, send) {
    match scope {
      @spec.Scope::Http(http) =>
        self.handle_http(http, receive, send) catch {
          error => {
            let body = Json::object({ "error": Json::string(error.to_string()) })
            self.send_json(send, 500, body)
          }
        }
      @spec.Scope::Lifespan(_) => ()
      @spec.Scope::WebSocket(_) =>
        self.send_json(
          send,
          400,
          Json::object({ "error": Json::string("websocket is not served here") }),
        )
      @spec.Scope::WebTransport(_) =>
        self.send_json(
          send,
          400,
          Json::object({
            "error": Json::string("webtransport is not served here"),
          }),
        )
    }
  }
}

///|
async fn Admin::handle_http(
  self : Admin,
  scope : @spec.HttpScope,
  receive : async () -> @spec.Event,
  send : async (@spec.Event) -> Unit,
) -> Unit {
  let path = scope.path
  let verb = scope.http_method
  match (verb, path) {
    ("GET", "/") => self.send_html(send, page())
    ("GET", "/api/tasks") => self.send_json(send, 200, self.tasks_json())
    ("GET", "/api/queues") => self.send_json(send, 200, self.queues_json())
    ("GET", "/api/dlq") => self.send_json(send, 200, self.dlq_json())
    ("GET", "/metrics") => {
      let queues = match self.inspector {
        Some(insp) => insp.queues()
        None => []
      }
      let dead_count = match self.dlq {
        Some(store) => store.dead_list(limit=0).length().to_int64()
        None => 0L
      }
      send(
        @spec.Event::HttpResponseStart(
          status=200,
          headers=[
            (
              "content-type", "application/openmetrics-text; version=1.0.0; charset=utf-8",
            ),
          ],
          trailers=false,
        ),
      )
      send(
        @spec.Event::HttpResponseBody(
          body=@utf8.encode(render_metrics(queues, dead_count~)),
          more_body=false,
        ),
      )
    }
    ("GET", "/api/events") => self.stream_events(send)
    ("POST", _) => {
      let body = read_body(receive)
      if path == "/api/dlq/purge" {
        let count = match self.dlq {
          Some(store) => store.dead_purge()
          None => 0L
        }
        self.send_json(
          send,
          200,
          Json::object({ "purged": Json::number(count.to_double()) }),
        )
      } else if path.has_prefix("/api/dlq/") && path.has_suffix("/replay") {
        let id = between(path, "/api/dlq/", "/replay")
        let ok = match self.dlq {
          Some(store) => @moontask.replay_dead(self.app.broker, store, id)
          None => false
        }
        self.send_json(
          send,
          if ok {
            200
          } else {
            404
          },
          Json::object({ "replayed": Json::boolean(ok) }),
        )
      } else if path.has_prefix("/api/results/") && path.has_suffix("/revoke") {
        let id = between(path, "/api/results/", "/revoke")
        self.revoke(id) catch {
          @tspec.Refused::Missing(_) =>
            self.send_json(
              send,
              409,
              Json::object({
                "error": Json::string("this app keeps no results"),
              }),
            )
          error => raise error
        }
        self.send_json(send, 200, Json::object({ "revoked": Json::string(id) }))
      } else if path.has_prefix("/api/tasks/") {
        let name = after(path, "/api/tasks/")
        let args = @moonjson.loads(body, flavor=@moonjson.commented) catch {
          _ => raise @tspec.Refused::Malformed(got=body)
        }
        let handle = self.app.send(name, args) catch {
          @tspec.Refused::Unknown(_) => {
            self.send_json(
              send,
              404,
              Json::object({
                "error": Json::string("no task registered as " + name),
              }),
            )
            return
          }
          error => raise error
        }
        self.send_json(
          send,
          202,
          Json::object({ "id": Json::string(handle.ids()[0]) }),
        )
      } else {
        self.send_json(
          send,
          404,
          Json::object({ "error": Json::string("no such route") }),
        )
      }
    }
    ("GET", _) =>
      if path.has_prefix("/api/results/") {
        let id = after(path, "/api/results/")
        self.send_json(send, 200, self.result_json(id))
      } else {
        self.send_json(
          send,
          404,
          Json::object({ "error": Json::string("no such route") }),
        )
      }
    (_, _) =>
      self.send_json(
        send,
        405,
        Json::object({ "error": Json::string("method not allowed") }),
      )
  }
}

///|
async fn Admin::stream_events(
  self : Admin,
  send : async (@spec.Event) -> Unit,
) -> Unit {
  @asgisse.start(send, extra=[("connection", "keep-alive")])
  let mut sent = 0
  while self.frames <= 0 || sent < self.frames {
    let counts = self.queues_json()
    let stopped = try {
      @asgisse.push(send, @httpsse.Event::of(frame_text(counts)))
      false
    } catch {
      _ => true
    }
    if stopped {
      return
    }
    sent = sent + 1
    @wait.nap(self.interval.to_int())
  }
  @asgisse.finish(send)
}

///|
fn frame_text(counts : Json) -> String {
  @moonjson.dumps(counts)
}

///|
async fn Admin::send_json(
  self : Admin,
  send : async (@spec.Event) -> Unit,
  status : Int32,
  body : Json,
) -> Unit {
  ignore(self)
  send(
    @spec.Event::HttpResponseStart(
      status~,
      headers=[("content-type", "application/json; charset=utf-8")],
      trailers=false,
    ),
  )
  send(
    @spec.Event::HttpResponseBody(
      body=@utf8.encode(@moonjson.dumps(body)),
      more_body=false,
    ),
  )
}

///|
async fn Admin::send_html(
  self : Admin,
  send : async (@spec.Event) -> Unit,
  body : String,
) -> Unit {
  ignore(self)
  send(
    @spec.Event::HttpResponseStart(
      status=200,
      headers=[("content-type", "text/html; charset=utf-8")],
      trailers=false,
    ),
  )
  send(@spec.Event::HttpResponseBody(body=@utf8.encode(body), more_body=false))
}

///|
async fn read_body(receive : async () -> @spec.Event) -> String {
  let builder = StringBuilder()
  let mut more = true
  while more {
    let event = receive()
    match event {
      @spec.Event::HttpRequest(body~, more_body~) => {
        builder.write_string(@utf8.decode_lossy(body[:]))
        more = more_body
      }
      @spec.Event::HttpDisconnect => break
      _ => break
    }
  }
  builder.to_string()
}

///|
fn after(path : String, prefix : String) -> String {
  path.unsafe_substring(start=prefix.length(), end=path.length())
}

///|
fn between(path : String, prefix : String, suffix : String) -> String {
  let rest = after(path, prefix)
  rest.unsafe_substring(start=0, end=rest.length() - suffix.length())
}
