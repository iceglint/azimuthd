//! One request per connection. Only the pinned API origin is dialled;
//! neither proxy environment nor a Location response can change the peer.
use super::{Binding, lease::Owner};
use crate::Result;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{io, time::Duration};
use tokio::{net::TcpStream, time::timeout};

impl Binding {
    pub async fn request(&self, method: &str, path: &str, body: &Value) -> Result<Value> {
        if !path.starts_with('/') || path.starts_with("//") || path.contains('\\') {
            return Err("Task API path must be origin-relative".into());
        }
        let (_, token) = self.owner().await?;
        let method = method.to_uppercase();
        let path = match path.strip_prefix("/cortex") {
            Some(rest) if rest.starts_with("/v1/") => rest,
            _ => path,
        };
        let seconds = if method == "POST" && path == "/v1/events/wait" {
            86400
        } else {
            150
        };
        let (code, bytes) = timeout(
            Duration::from_secs(seconds),
            self.send(&method, path, body, &token, true),
        )
        .await
        .map_err(|_| "timed out")??;
        let failed = !(200..300).contains(&code);
        let text = if failed {
            format!("HTTP {code}: {}", String::from_utf8_lossy(&bytes))
        } else {
            String::from_utf8(bytes)?
        };
        Ok(super::text(text, failed))
    }

    pub async fn authorized(&self, owner: &Owner) -> bool {
        if self.owner().await.as_ref().ok() != Some(owner) {
            return false;
        }
        if self.origin.scheme_str() == Some("https") {
            return self
                .worker("check", json!({"owner":owner}))
                .await
                .is_ok_and(|v| v == true);
        }
        // Anonymous documentation is available even after revocation.
        let check = self.send(
            "GET",
            "/v1/grant?include_catalog=false",
            &Value::Null,
            &owner.1,
            false,
        );
        match timeout(Duration::from_secs(2), check).await {
            Err(_) => true, // A slow API is not revocation.
            Ok(Ok((status, _))) => !matches!(status, 401 | 403 | 404 | 410),
            Ok(Err(e)) => !e
                .downcast_ref::<io::Error>()
                .is_some_and(|e| e.kind() == io::ErrorKind::ConnectionRefused),
        }
    }

    async fn send(
        &self,
        method: &str,
        path: &str,
        body: &Value,
        token: &str,
        read_body: bool,
    ) -> Result<(u16, Vec<u8>)> {
        let authority = self.origin.authority().ok_or("invalid task API origin")?;
        let host = authority.host().trim_matches(['[', ']']);
        let target = format!("{}{}", self.origin.path().trim_end_matches('/'), path);
        let mut request = Request::builder()
            .method(method)
            .uri(target)
            .header("Host", authority.as_str())
            .header("X-Azimuth-Task", token)
            .header("Connection", "close");
        let bytes = if body.is_null() {
            Bytes::new()
        } else {
            request = request.header("Content-Type", "application/json");
            Bytes::from(serde_json::to_vec(body)?)
        };
        let request = request.body(Full::new(bytes))?;
        let stream = TcpStream::connect((host, authority.port_u16().unwrap_or(80)))
            .await
            .map_err(|e| io::Error::new(e.kind(), format!("<urlopen error {e}>")))?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(connection);
        let response = sender.send_request(request).await?;
        let code = response.status().as_u16();
        let bytes = if read_body {
            response.into_body().collect().await?.to_bytes().to_vec()
        } else {
            Vec::new()
        };
        Ok((code, bytes))
    }
}
