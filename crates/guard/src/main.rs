use std::process::ExitCode;

fn main() -> ExitCode {
    let given: Vec<String> = std::env::args().skip(1).collect();
    if given == ["--version"] {
        println!("windlet-node-docker-guard {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    #[cfg(unix)]
    {
        match serve::run(&given) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("windlet-node-docker-guard: {e}");
                ExitCode::FAILURE
            }
        }
    }
    #[cfg(not(unix))]
    {
        eprintln!("windlet-node-docker-guard runs on Linux");
        ExitCode::FAILURE
    }
}

#[cfg(unix)]
mod serve {
    use std::convert::Infallible;
    use std::path::PathBuf;
    use std::sync::Arc;

    use bytes::Bytes;
    use http_body_util::combinators::BoxBody;
    use http_body_util::{BodyExt, Full, Limited};
    use hyper::body::Incoming;
    use hyper::header::{HeaderValue, CONTENT_LENGTH, CONTENT_TYPE, TRANSFER_ENCODING};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Method, Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use serde_json::Value;
    use tokio::net::{UnixListener, UnixStream};
    use windlet_node_docker_guard::{Engine, Guard, Rules};

    /// The most a request's body may hold: a container's or network's description is a few kilobytes.
    const MOST_BODY: usize = 1 << 20;

    type Out = BoxBody<Bytes, hyper::Error>;

    /// The engine's own socket, which the guard alone reaches.
    struct Socket {
        engine: PathBuf,
    }

    struct Args {
        engine: PathBuf,
        listen: Option<PathBuf>,
        caller: String,
        rules: Rules,
    }

    fn args(given: &[String]) -> Result<Args, String> {
        let mut args = Args {
            engine: PathBuf::from("/var/run/docker.sock"),
            listen: None,
            caller: String::new(),
            rules: Rules::default(),
        };
        let mut i = 0;
        while i < given.len() {
            let value = given
                .get(i + 1)
                .cloned()
                .ok_or_else(|| format!("{} needs a value", given[i]))?;
            match given[i].as_str() {
                "--engine" => args.engine = PathBuf::from(value),
                "--listen" => args.listen = Some(PathBuf::from(value)),
                "--caller" => args.caller = value,
                "--bind-under" => args.rules.bind_under.push(value),
                "--bind-file" => args.rules.bind_files.push(value),
                "--publish-on" => args.rules.publish_on.push(value),
                other => return Err(format!("{other} is not an option of the guard")),
            }
            i += 2;
        }
        if args.caller.is_empty() {
            return Err("--caller names the user the guard answers".into());
        }
        for dir in args.rules.bind_under.iter().chain(&args.rules.bind_files) {
            if !dir.starts_with('/') {
                return Err(format!("{dir} is not an absolute path"));
            }
        }
        Ok(args)
    }

    pub fn run(given: &[String]) -> Result<(), String> {
        let mut args = args(given)?;
        let passwd = std::fs::read_to_string("/etc/passwd").map_err(|e| format!("/etc/passwd cannot be read: {e}"))?;
        let caller = windlet_node_disk::peer_in(&passwd, &args.caller)
            .ok_or_else(|| format!("--caller {} is no user in /etc/passwd", args.caller))?;
        args.rules.caller_uid = caller.uid;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        runtime.block_on(async move {
            let listener = listener(args.listen.as_deref())?;
            let guard = Arc::new(Guard::new(Socket { engine: args.engine }, args.rules));
            eprintln!("windlet-node-docker-guard: answering uid {} only", caller.uid);
            loop {
                let (stream, _) = listener.accept().await.map_err(|e| format!("the socket: {e}"))?;
                match stream.peer_cred() {
                    Ok(cred) if cred.uid() == caller.uid => {}
                    Ok(cred) => {
                        eprintln!(
                            "windlet-node-docker-guard: uid {} is not the member's, and is refused",
                            cred.uid()
                        );
                        continue;
                    }
                    Err(e) => {
                        eprintln!("windlet-node-docker-guard: the caller cannot be told: {e}");
                        continue;
                    }
                }
                let guard = guard.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req| handle(guard.clone(), req));
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        })
    }

    /// The socket systemd hands over (`LISTEN_FDS`), or one bound at `--listen`.
    fn listener(listen: Option<&std::path::Path>) -> Result<UnixListener, String> {
        use std::os::fd::FromRawFd;
        let handed = std::env::var("LISTEN_PID").ok().and_then(|p| p.parse::<u32>().ok()) == Some(std::process::id())
            && std::env::var("LISTEN_FDS").ok().as_deref() == Some("1");
        let std_listener = match (handed, listen) {
            (true, _) => unsafe { std::os::unix::net::UnixListener::from_raw_fd(3) },
            (false, Some(path)) => {
                let _ = std::fs::remove_file(path);
                std::os::unix::net::UnixListener::bind(path).map_err(|e| format!("{}: {e}", path.display()))?
            }
            (false, None) => return Err("no socket was handed over by systemd, and no --listen is given".into()),
        };
        std_listener.set_nonblocking(true).map_err(|e| e.to_string())?;
        UnixListener::from_std(std_listener).map_err(|e| e.to_string())
    }

    fn answer(status: StatusCode, message: &str) -> Response<Out> {
        let body = serde_json::json!({ "message": message }).to_string();
        let mut response = Response::new(Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed());
        *response.status_mut() = status;
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        response
    }

    async fn handle(guard: Arc<Guard<Socket>>, req: Request<Incoming>) -> Result<Response<Out>, Infallible> {
        let (parts, body) = req.into_parts();
        let body = match Limited::new(body, MOST_BODY).collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(_) => {
                return Ok(answer(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "windlet-node-docker-guard: the body is too long",
                ))
            }
        };
        let path = parts.uri.path().to_string();
        let query = parts.uri.query().map(str::to_string);
        let body = match guard
            .decide(parts.method.as_str(), &path, query.as_deref(), &body)
            .await
        {
            Ok(passed) => Bytes::from(passed),
            Err(why) => {
                eprintln!("windlet-node-docker-guard: refused {} {path}: {why}", parts.method);
                return Ok(answer(
                    StatusCode::FORBIDDEN,
                    &format!("windlet-node-docker-guard refuses {} {path}: {why}", parts.method),
                ));
            }
        };
        let mut request = Request::from_parts(parts, Full::new(body.clone()));
        request.headers_mut().remove(TRANSFER_ENCODING);
        request
            .headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from(body.len()));
        match body.is_empty() {
            true => request.headers_mut().remove(CONTENT_TYPE),
            false => request
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json")),
        };
        match guard.engine().send(request).await {
            Ok(response) => Ok(response.map(|b| b.boxed())),
            Err(e) => Ok(answer(
                StatusCode::BAD_GATEWAY,
                &format!("windlet-node-docker-guard: the engine: {e}"),
            )),
        }
    }

    impl Socket {
        async fn send<B>(&self, request: Request<B>) -> Result<Response<Incoming>, String>
        where
            B: hyper::body::Body + Send + 'static,
            B::Data: Send,
            B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
        {
            let stream = UnixStream::connect(&self.engine)
                .await
                .map_err(|e| format!("{}: {e}", self.engine.display()))?;
            let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .map_err(|e| e.to_string())?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            sender.send_request(request).await.map_err(|e| e.to_string())
        }
    }

    impl Engine for Socket {
        async fn read(&self, path: &str) -> Result<Option<Value>, String> {
            let request = Request::builder()
                .method(Method::GET)
                .uri(path)
                .header("Host", "docker")
                .body(Full::new(Bytes::new()))
                .map_err(|e| e.to_string())?;
            let response = self.send(request).await?;
            let status = response.status();
            if status == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            let bytes = Limited::new(response.into_body(), 16 << 20)
                .collect()
                .await
                .map_err(|e| e.to_string())?
                .to_bytes();
            if !status.is_success() {
                return Err(format!("the engine answered {status} to {path}"));
            }
            serde_json::from_slice(&bytes).map(Some).map_err(|e| e.to_string())
        }
    }
}
