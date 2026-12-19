//! Reframe exactly one HTTP message; only a successful CONNECT becomes a byte pipe.
use super::{Config, Endpoint, route::Stream};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HOST, HeaderMap, HeaderValue};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, Uri, Version};
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{self, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::time::timeout;

type Reply = Response<UnsyncBoxBody<Bytes, hyper::Error>>;
const BAD: StatusCode = StatusCode::BAD_REQUEST;

pub async fn serve<S: Stream + 'static>(mut client: S, cfg: Arc<Config>) {
    let deadline = Duration::from_secs_f64(cfg.header_timeout);
    let prefix = match timeout(deadline, read_head(&mut client)).await {
        Ok(Ok(head)) => head,
        failure => {
            let code = if failure.is_err() {
                StatusCode::BAD_GATEWAY
            } else {
                BAD
            };
            let message =
                format!("HTTP/1.1 {code}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
            let _ = client.write_all(message.as_bytes()).await;
            return;
        }
    };
    let (reader, writer) = io::split(client);
    let stream = io::join(std::io::Cursor::new(prefix).chain(reader), writer);
    let service = service_fn(move |request| {
        let cfg = cfg.clone();
        async move { Ok::<_, Infallible>(forward(request, cfg).await.unwrap_or_else(error)) }
    });
    let _ = hyper::server::conn::http1::Builder::new()
        .keep_alive(false)
        .half_close(true)
        .max_headers(16_384)
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await;
}

// Hyper normalizes Content-Length away when Transfer-Encoding is present.
// Reject ambiguity before that normalization; hyper owns all actual framing.
async fn read_head(client: &mut impl Stream) -> io::Result<Bytes> {
    let mut reader = BufReader::new(client.take(65536 + 4));
    let mut head = Vec::new();
    let mut length = false;
    let mut chunked = false;
    loop {
        let start = head.len();
        reader.read_until(b'\n', &mut head).await?;
        let line = head[start..]
            .strip_suffix(b"\r\n")
            .ok_or(io::ErrorKind::InvalidData)?;
        if line.is_empty() {
            if start == 0 || (length && chunked) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            head.extend_from_slice(reader.buffer());
            return Ok(head.into());
        }
        if start > 0 {
            let colon = line
                .iter()
                .position(|b| *b == b':')
                .ok_or(io::ErrorKind::InvalidData)?;
            let key = &line[..colon];
            if key.eq_ignore_ascii_case(b"content-length") {
                length = true;
            } else if key.eq_ignore_ascii_case(b"transfer-encoding") {
                if chunked
                    || !line[colon + 1..]
                        .trim_ascii()
                        .eq_ignore_ascii_case(b"chunked")
                {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                chunked = true;
            }
        }
    }
}

async fn forward(mut request: Request<Incoming>, cfg: Arc<Config>) -> Result<Reply, StatusCode> {
    let hosts = request.headers().get_all(HOST).iter().count();
    if hosts > 1 || (request.version() == Version::HTTP_11 && hosts != 1) {
        return Err(BAD);
    }
    let tunnel = request.method() == Method::CONNECT;
    let (endpoint, authority) = target(request.uri(), tunnel, &cfg)?;
    if cfg.ingress.as_ref() == Some(&endpoint)
        && (tunnel || !cfg.ingress_allowed(request.uri().path()).await)
    {
        return Err(StatusCode::NOT_FOUND);
    }
    if tunnel {
        if request.headers().contains_key("transfer-encoding")
            || request
                .headers()
                .get("content-length")
                .is_some_and(|v| v != "0")
        {
            return Err(BAD);
        }
        let mut remote = cfg.connect(&endpoint).await?;
        let upgrade = hyper::upgrade::on(request);
        tokio::spawn(async move {
            if let Ok(client) = upgrade.await {
                let _ = io::copy_bidirectional(&mut TokioIo::new(client), &mut remote).await;
            }
        });
        return Ok(Response::new(full(Bytes::new())));
    }

    let origin = request.uri().path_and_query().cloned().ok_or(BAD)?;
    *request.uri_mut() = Uri::builder()
        .path_and_query(origin)
        .build()
        .map_err(|_| BAD)?;
    *request.version_mut() = Version::HTTP_11;
    let headers = request.headers_mut();
    let chunked = headers.contains_key("transfer-encoding");
    remove_hop_headers(headers);
    if chunked {
        // Hyper does not infer an unknown-length upload on GET/HEAD.
        headers.insert("transfer-encoding", HeaderValue::from_static("chunked"));
    }
    headers.remove("expect");
    headers.insert(HOST, HeaderValue::from_str(&authority).map_err(|_| BAD)?);
    headers.insert(CONNECTION, HeaderValue::from_static("close"));
    let remote = cfg.connect(&endpoint).await?;
    let (mut sender, conn) = hyper::client::conn::http1::Builder::new()
        .max_headers(16_384)
        .handshake(TokioIo::new(remote))
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    tokio::spawn(conn);
    let mut response = sender
        .send_request(request)
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    remove_hop_headers(response.headers_mut());
    Ok(response.map(BodyExt::boxed_unsync))
}

fn target(uri: &Uri, tunnel: bool, cfg: &Config) -> Result<(Endpoint, String), StatusCode> {
    if !tunnel && uri.authority().is_none() && uri.path().starts_with('/') {
        let (host, port) = cfg.ingress.as_ref().ok_or(BAD)?;
        let authority = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        return Ok(((host.clone(), *port), authority));
    }
    if (tunnel && (uri.scheme().is_some() || uri.path_and_query().is_some()))
        || (!tunnel && uri.scheme_str() != Some("http"))
    {
        return Err(BAD);
    }
    let authority = uri.authority().ok_or(BAD)?;
    let host = authority
        .host()
        .trim_matches(['[', ']'])
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if authority.host().starts_with('[') && host.parse::<std::net::Ipv6Addr>().is_err() {
        return Err(BAD);
    }
    let default = if tunnel { 443 } else { 80 };
    let port = match authority
        .as_str()
        .strip_prefix(authority.host())
        .ok_or(BAD)?
    {
        "" => default,
        suffix => suffix
            .strip_prefix(':')
            .ok_or(BAD)?
            .parse::<u16>()
            .map_err(|_| BAD)?,
    };
    if port == 0 || host.is_empty() || authority.as_str().contains(['@', '%', '\\']) {
        return Err(BAD);
    }
    Ok(((host, port), authority.to_string()))
}

fn remove_hop_headers(headers: &mut HeaderMap) {
    let names: Vec<_> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|h| h.to_str().ok())
        .flat_map(|v| v.split(',').map(|s| s.trim().to_owned()))
        .collect();
    for name in names {
        headers.remove(name);
    }
    for name in [
        "connection",
        "proxy-authorization",
        "proxy-authenticate",
        "proxy-connection",
        "keep-alive",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

fn full(body: Bytes) -> UnsyncBoxBody<Bytes, hyper::Error> {
    Full::new(body)
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn error(code: StatusCode) -> Reply {
    let mut response = Response::new(full(format!("{code}\n").into()));
    *response.status_mut() = code;
    response.headers_mut().insert(
        "content-type",
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}
