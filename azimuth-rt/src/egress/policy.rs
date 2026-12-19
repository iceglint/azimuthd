//! Validate entire address sets before dialing; delegate only non-local DNS names.
use super::{Config, Endpoint};
use crate::Result;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixStream, lookup_host};

impl Config {
    pub fn validate(&mut self) -> Result {
        for seconds in [
            self.header_timeout,
            self.direct_connect_timeout,
            self.upstream_connect_timeout,
        ] {
            Duration::try_from_secs_f64(seconds)?;
        }
        for (host, port) in self.api_endpoint.iter().chain(&self.ingress) {
            if !host.parse::<IpAddr>()?.is_loopback() || *port == 0 {
                return Err("expected loopback service".into());
            }
        }
        if self.ingress.is_some() && self.ingress == self.api_endpoint {
            return Err("ingress must be distinct from API".into());
        }
        if self.ingress.is_some()
            && (!self.allowed_local_endpoints.is_empty()
                || self.upstream_proxy.is_some()
                    && (self.upstream_proxy == self.api_endpoint
                        || self.upstream_proxy == self.ingress))
        {
            return Err("conflicting service scope".into());
        }
        for ip in &mut self.self_ips {
            *ip = ip.to_canonical();
        }
        Ok(())
    }

    pub fn local(&self, target: &Endpoint) -> bool {
        self.api_endpoint.as_ref() == Some(target)
            || self.ingress.as_ref() == Some(target)
            || self.allowed_local_endpoints.contains(target)
    }

    pub async fn resolve(&self, target: &Endpoint) -> Result<Vec<SocketAddr>> {
        let (host, port) = target;
        let local = self.local(target);
        if !local && local_name(host) {
            return Ok(vec![]);
        }
        let answers: Vec<IpAddr> = if let Ok(ip) = host.parse() {
            vec![ip]
        } else if let Some(path) = &self.resolver {
            // Only configured for an explicit host-supplied resolver callback.
            let mut resolver = UnixStream::connect(path).await?;
            resolver.write_all(&serde_json::to_vec(target)?).await?;
            resolver.shutdown().await?;
            let mut reply = Vec::new();
            resolver.read_to_end(&mut reply).await?;
            serde_json::from_slice(&reply)?
        } else {
            lookup_host((host.as_str(), *port))
                .await?
                .map(|addr| addr.ip())
                .collect()
        };
        let mut validated = Vec::new();
        for ip in answers {
            if !local && (!public(ip) || self.self_ips.contains(&ip.to_canonical())) {
                return Ok(vec![]);
            }
            let addr = SocketAddr::new(ip, *port);
            if !validated.contains(&addr) {
                validated.push(addr);
            }
        }
        Ok(validated)
    }

    // The host resolves the longest configured route and rechecks this grant.
    // One raw path per connection, with no query string, headers or body.
    pub async fn ingress_allowed(&self, path: &str) -> bool {
        let Some(socket) = &self.ingress_check else {
            return false;
        };
        let check = async {
            let mut stream = UnixStream::connect(socket).await?;
            stream.write_all(path.as_bytes()).await?;
            stream.shutdown().await?;
            stream.read_u8().await
        };
        matches!(
            tokio::time::timeout(Duration::from_secs(2), check).await,
            Ok(Ok(b'1'))
        )
    }
}

// A host interface can appear between an upstream attempt and direct fallback.
// Keep the original DNS batch but refresh local addresses before dialing.
pub async fn off_host(batch: &[SocketAddr]) -> bool {
    let snapshot = tokio::task::spawn_blocking(|| {
        let interfaces = nix::ifaddrs::getifaddrs()?;
        Ok::<Vec<_>, nix::errno::Errno>(
            interfaces
                .filter_map(|iface| {
                    let addr = iface.address?;
                    addr.as_sockaddr_in()
                        .map(|v| IpAddr::V4(v.ip()))
                        .or_else(|| addr.as_sockaddr_in6().map(|v| IpAddr::V6(v.ip())))
                })
                .collect(),
        )
    })
    .await;
    matches!(snapshot, Ok(Ok(ips)) if excludes_host(batch, &ips))
}

fn excludes_host(batch: &[SocketAddr], ips: &[IpAddr]) -> bool {
    !ips.is_empty()
        && !ips.iter().any(|ip| {
            batch
                .iter()
                .any(|addr| addr.ip().to_canonical() == ip.to_canonical())
        })
}

#[test]
fn a_new_interface_invalidates_the_entire_cached_dns_batch() {
    let batch = [
        "93.184.216.34:80".parse().unwrap(),
        "[::ffff:93.184.216.35]:80".parse().unwrap(),
    ];
    let mut interfaces = vec!["127.0.0.1".parse().unwrap()];
    assert!(excludes_host(&batch, &interfaces));
    interfaces.push("93.184.216.35".parse().unwrap());
    assert!(!excludes_host(&batch, &interfaces));
}

fn local_name(host: &str) -> bool {
    matches!(
        host,
        "localhost" | "ip6-localhost" | "ip6-loopback" | "home.arpa"
    ) || [".localhost", ".internal", ".local", ".home.arpa"]
        .iter()
        .any(|s| host.ends_with(s))
}

pub fn proxy_domain(host: &str) -> bool {
    // Keep numeric forms such as 127.1 and 0x7f000001 on the IP validation path.
    !local_name(host)
        && host.split('.').all(|label| {
            !label.is_empty()
                && label
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        })
        && !host.split('.').all(|label| {
            label.bytes().all(|c| c.is_ascii_digit())
                || label
                    .strip_prefix("0x")
                    .is_some_and(|s| s.bytes().all(|c| c.is_ascii_hexdigit()))
        })
}

// Mirror network_scope's globally routable unicast policy (IANA special-use
// registries), including the globally reachable exceptions inside 2001::/23.
fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => public_v4(v4),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return public_v4(v4);
            }
            match v6.segments() {
                [0x2001, 1, 0, 0, 0, 0, 0, 1 | 2]
                | [0x2001, 3 | 0x20..=0x3f, ..]
                | [0x2001, 4, 0x112, ..] => true,
                [0x2001, 0..=0x1ff | 0xdb8, ..] | [0x2002, ..] | [0x3fff, 0..=0xfff, ..] => false,
                [0x2000..=0x3fff, ..] => true,
                _ => false,
            }
        }
    }
}

fn public_v4(ip: Ipv4Addr) -> bool {
    match ip.octets() {
        [192, 0, 0, 9 | 10] => true,
        [0 | 10 | 127 | 224..=255, ..]
        | [100, 64..=127, ..]
        | [169, 254, ..]
        | [172, 16..=31, ..]
        | [192, 168, ..]
        | [192, 0, 0 | 2, _]
        | [198, 18 | 19, ..]
        | [198, 51, 100, _]
        | [203, 0, 113, _] => false,
        _ => true,
    }
}
