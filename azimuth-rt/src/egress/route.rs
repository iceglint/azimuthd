//! A trusted proxy can resolve names. Direct connections take only SocketAddr.
use super::{
    Config, Endpoint,
    policy::{off_host, proxy_domain},
};
use bytes::Bytes;
use http_body_util::Empty;
use hyper::{Request, StatusCode, client::conn::http1};
use hyper_util::rt::TokioIo;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::time::timeout;

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
pub type Remote = Box<dyn Stream>;

impl Config {
    pub async fn connect(&self, target: &Endpoint) -> Result<Remote, StatusCode> {
        let (host, port) = target;
        let proxy = self.upstream_proxy.as_ref().filter(|_| !self.local(target));
        let direct_first = self.direct_suffixes.iter().any(|s| {
            host == s.trim_start_matches('.') || (s.starts_with('.') && host.ends_with(s))
        });
        // Resolve lazily and share one validated batch across both hops.
        // A failed local lookup must not preempt an independent trusted proxy.
        let mut resolved = None;
        let mut blocked = false;
        for via in [!direct_first, direct_first] {
            if via {
                let Some(proxy) = proxy else { continue };
                if self.upstream_enforces_public_dns && proxy_domain(host) {
                    if let Ok(stream) = self.tunnel(proxy, format!("{host}:{port}")).await {
                        return Ok(stream);
                    }
                    continue;
                }
            }
            let addresses = match &resolved {
                Some(addresses) => addresses,
                None => {
                    let deadline = Duration::from_secs_f64(self.header_timeout);
                    let batch = timeout(deadline, self.resolve(target)).await;
                    resolved.insert(batch.ok().and_then(Result::ok).unwrap_or_default())
                }
            };
            for &addr in addresses {
                if blocked || !self.local(target) && !off_host(addresses).await {
                    blocked = true;
                    break;
                }
                if let Some(proxy) = proxy.filter(|_| via) {
                    if let Ok(stream) = self.tunnel(proxy, addr.to_string()).await {
                        return Ok(stream);
                    }
                } else if let Ok(Ok(stream)) = timeout(
                    Duration::from_secs_f64(self.direct_connect_timeout),
                    TcpStream::connect(addr),
                )
                .await
                {
                    return Ok(Box::new(stream));
                }
            }
        }
        if blocked || resolved.is_none_or(|addresses| addresses.is_empty()) {
            return Err(StatusCode::FORBIDDEN);
        }
        Err(StatusCode::BAD_GATEWAY)
    }

    async fn tunnel(&self, (host, port): &Endpoint, authority: String) -> crate::Result<Remote> {
        let deadline = Duration::from_secs_f64(self.upstream_connect_timeout);
        let proxy = timeout(deadline, TcpStream::connect((host.as_str(), *port))).await??;
        let (mut sender, conn) = http1::handshake(TokioIo::new(proxy)).await?;
        let request = Request::builder()
            .method("CONNECT")
            .uri(&authority)
            .header("host", &authority)
            .body(Empty::<Bytes>::new())?;
        // Poll the connection in this task so a timed-out attempt cannot leak
        // a background driver. Upgraded retains any bytes read past the head.
        let upgrade = async {
            let response = sender.send_request(request).await?;
            if response.status() != StatusCode::OK {
                return Err::<_, Box<dyn std::error::Error + Send + Sync>>(
                    "proxy denied CONNECT".into(),
                );
            }
            Ok(hyper::upgrade::on(response).await?)
        };
        let drive = async { Ok(conn.with_upgrades().await?) };
        let (stream, ()) = timeout(deadline, async { tokio::try_join!(upgrade, drive) }).await??;
        Ok(Box::new(TokioIo::new(stream)))
    }
}
