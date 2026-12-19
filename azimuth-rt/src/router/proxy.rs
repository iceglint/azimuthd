//! One fresh upstream HTTP/1 connection per request. Hyper owns framing on both
//! hops; only small, replayable JSON requests are collected.
mod events;

use super::{Result, Route, Router, Spec};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Method, Request, Response,
    body::{Body, Frame, Incoming},
    client,
    header::*,
    server,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::UnixStream,
    sync::mpsc,
    task, time,
};

type Wire = UnsyncBoxBody<Bytes, hyper::Error>;
pub(super) type Reply = Response<ReplyBody>;

pub(super) async fn serve<T: AsyncRead + AsyncWrite + Unpin + 'static>(
    io: T,
    router: Rc<Router>,
    route: Rc<Route>,
    local: bool,
) {
    let service = service_fn(move |request: Request<Incoming>| {
        let router = router.clone();
        let route = route.clone();
        async move {
            let response =
                if route.state() == "retired" || route.spec.borrow().protocol == "control" {
                    json_reply(503, json!({"error":"route_unavailable"}))
                } else if request.uri().path().starts_with("/_router/") {
                    router.management(route, local, request).await
                } else if route.spec.borrow().protocol == "management" {
                    json_reply(404, json!({"error":"unknown_router_operation"}))
                } else {
                    proxy(route, request).await
                };
            Ok::<_, Infallible>(response)
        }
    });
    let _ = server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(io), service)
        .await;
}

fn full(bytes: Bytes) -> Wire {
    Full::new(bytes)
        .map_err(|never| match never {})
        .boxed_unsync()
}

pub(super) fn json_reply(status: u16, value: Value) -> Reply {
    let mut reply = Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json");
    if status >= 400 {
        reply = reply.header(CONNECTION, "close")
    }
    reply
        .body(ReplyBody::Json(full(value.to_string().into())))
        .unwrap()
}

// RFC 9110 §7.6.1: do not forward Connection options or hop-by-hop fields.
fn strip(headers: &mut HeaderMap) {
    let options: Vec<_> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .filter_map(|s| HeaderName::from_bytes(s.trim().as_bytes()).ok())
        .collect();
    for name in options {
        headers.remove(name);
    }
    for name in [
        CONNECTION,
        TRANSFER_ENCODING,
        TE,
        UPGRADE,
        PROXY_AUTHENTICATE,
        PROXY_AUTHORIZATION,
        HeaderName::from_static("keep-alive"),
        HeaderName::from_static("proxy-connection"),
    ] {
        headers.remove(name);
    }
}

// Dropping the response, including cancellation during a header wait, closes
// its upstream driver. Detached connection tasks must not outlive SSE clients.
pub(super) struct Driver(task::JoinHandle<()>);
impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort()
    }
}

async fn send(stream: UnixStream, request: Request<Wire>) -> Result<(Response<Incoming>, Driver)> {
    let (mut sender, connection) = client::conn::http1::handshake(TokioIo::new(stream)).await?;
    let driver = Driver(task::spawn_local(async move {
        let _ = connection.await;
    }));
    Ok((sender.send_request(request).await?, driver))
}

pub(super) async fn health(spec: &Spec) -> Result<Value> {
    let stream = UnixStream::connect(spec.health_socket.as_ref().unwrap_or(&spec.upstream)).await?;
    let request = Request::get(spec.health_path.as_deref().unwrap_or("/health"))
        .header(HOST, "localhost")
        .header(CONNECTION, "close")
        .body(full(Bytes::new()))?;
    let (response, _driver) = send(stream, request).await?;
    if response.status() != 200 {
        return Err("health unavailable".into());
    }
    Ok(serde_json::from_slice(
        &response.into_body().collect().await?.to_bytes(),
    )?)
}
async fn proxy(route: Rc<Route>, request: Request<Incoming>) -> Reply {
    let (mut head, body) = request.into_parts();
    let size = body.size_hint().exact();
    let json = head
        .headers
        .get(CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().starts_with(b"application/json"));
    let mut safe = matches!(head.method, Method::GET | Method::HEAD | Method::OPTIONS);
    let mut streaming = None;
    let replay = if size == Some(0) {
        Bytes::new()
    } else if json && size.is_some_and(|n| n <= 1024 * 1024) {
        let Ok(data) = body.collect().await else {
            return json_reply(400, json!({"error":"incomplete_body"}));
        };
        let bytes = data.to_bytes();
        safe |=
            serde_json::from_slice::<Value>(&bytes)
                .ok()
                .is_some_and(|v| match &v["request_key"] {
                    Value::String(key) => !key.is_empty(),
                    Value::Number(n) => n.as_f64() != Some(0.0),
                    Value::Bool(b) => *b,
                    _ => false,
                });
        bytes
    } else {
        streaming = Some(body.boxed_unsync());
        safe = false;
        Bytes::new()
    };
    strip(&mut head.headers);
    if size.is_none() {
        head.headers
            .insert(TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
    }
    head.headers.remove(EXPECT); // Hyper handles downstream 100-continue.
    head.headers
        .insert(CONNECTION, HeaderValue::from_static("close"));
    head.version = hyper::Version::HTTP_11;
    let failed = || json_reply(502, json!({"error":"upstream_unavailable"}));
    let expired = || json_reply(504, json!({"error":"upstream_recovery_timeout"}));
    let mut retry_until = None;
    loop {
        // Health can stay green across repeated business EOFs. A single
        // request owns one retry deadline, never a timeout on admitted work.
        let admission = if let Some(deadline) = retry_until {
            if time::Instant::now() >= deadline {
                return expired();
            }
            let Ok(result) = time::timeout_at(deadline, route.connect()).await else {
                return expired();
            };
            result
        } else {
            route.connect().await
        };
        let (stream, active) = match admission {
            Ok(pair) => pair,
            Err(e) if e.kind() == io::ErrorKind::TimedOut => return expired(),
            Err(_) => return failed(),
        };
        let body = streaming.take().unwrap_or_else(|| full(replay.clone()));
        let request = Request::from_parts(head.clone(), body);
        let (response, driver) = match send(stream, request).await {
            Ok(pair) => pair,
            Err(_) if safe => {
                retry_until.get_or_insert_with(|| {
                    let limit = route.spec.borrow().hold_timeout.unwrap_or(30.0);
                    time::Instant::now() + Duration::from_secs_f64(limit.max(0.0))
                });
                route.recover();
                continue;
            }
            Err(_) => return failed(),
        };
        let sse = is_sse(&response) && safe && head.method != Method::HEAD;
        let (mut parts, body) = response.into_parts();
        strip(&mut parts.headers);
        parts.version = hyper::Version::HTTP_11;
        if sse {
            drop(active);
            parts.headers.remove(CONTENT_LENGTH);
            parts
                .headers
                .insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            let (tx, rx) = mpsc::channel(1);
            let relay = task::spawn_local(events::relay(tx, route, head, replay, body, driver));
            return Response::from_parts(
                parts,
                ReplyBody::Events {
                    rx,
                    _relay: Driver(relay),
                },
            );
        }
        return Response::from_parts(
            parts,
            ReplyBody::Forward {
                body,
                _driver: driver,
                _active: active,
            },
        );
    }
}

type Chunk = std::result::Result<Frame<Bytes>, hyper::Error>;
// Normal replies are polled directly by Hyper. The only channel is the
// single-slot handoff for SSE, whose upstream changes during a response.
pub(super) enum ReplyBody {
    Json(Wire),
    Forward {
        body: Incoming,
        _driver: Driver,
        _active: super::drain::Active,
    },
    Events {
        rx: mpsc::Receiver<Chunk>,
        _relay: Driver,
    },
}

impl Body for ReplyBody {
    type Data = Bytes;
    type Error = hyper::Error;
    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Chunk>> {
        match self.get_mut() {
            Self::Json(body) => Pin::new(body).poll_frame(cx),
            Self::Forward { body, .. } => Pin::new(body).poll_frame(cx),
            Self::Events { rx, .. } => rx.poll_recv(cx),
        }
    }
    fn size_hint(&self) -> hyper::body::SizeHint {
        match self {
            Self::Json(body) => body.size_hint(),
            Self::Forward { body, .. } => body.size_hint(),
            Self::Events { .. } => Default::default(),
        }
    }
}

fn is_sse(response: &Response<Incoming>) -> bool {
    response.status() == 200
        && response
            .headers()
            .get(CONTENT_TYPE)
            .is_some_and(|v| v.as_bytes().starts_with(b"text/event-stream"))
}
