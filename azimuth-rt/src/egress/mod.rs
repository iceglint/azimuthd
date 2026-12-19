//! One process per workspace gateway. The parent owns its lifetime via stdin.
mod policy;
mod proxy;
mod route;

use crate::Result;
use serde::Deserialize;
use std::net::IpAddr;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{TcpListener, UnixListener};

type Endpoint = (String, u16);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    uds: Option<PathBuf>,
    api_endpoint: Option<Endpoint>,
    ingress: Option<Endpoint>,
    ingress_check: Option<PathBuf>,
    allowed_local_endpoints: Vec<Endpoint>,
    self_ips: Vec<IpAddr>,
    upstream_proxy: Option<Endpoint>,
    #[serde(default)]
    upstream_enforces_public_dns: bool,
    direct_suffixes: Vec<String>,
    direct_connect_timeout: f64,
    upstream_connect_timeout: f64,
    header_timeout: f64,
    resolver: Option<PathBuf>,
}

pub fn run(args: Vec<std::ffi::OsString>) -> Result {
    if !args.is_empty() {
        if args == ["--help"] {
            println!(
                "egress-gateway: stdin JSON line from WorkspaceFilterGateway; stdout port (0 for UDS); stdin EOF stops the gateway"
            );
            return Ok(());
        }
        return Err("unexpected arguments; see egress-gateway --help".into());
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(serve());
    // A libc resolver call already running in the blocking pool cannot be cancelled.
    runtime.shutdown_background();
    result
}

async fn serve() -> Result {
    let mut owner = BufReader::new(tokio::io::stdin()).lines();
    let mut config: Config =
        serde_json::from_str(&owner.next_line().await?.ok_or("missing config")?)?;
    config.validate()?;
    let cfg = Arc::new(config);
    let listener = Listener::bind(cfg.uds.clone()).await?;
    println!("{}", listener.port()?);
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        tokio::select! {
            _ = owner.next_line() => break,
            _ = terminate.recv() => break,
            result = listener.accept(cfg.clone()) => {
                if let Err(error) = result {
                    eprintln!("gateway accept: {error}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }
    Ok(())
}

enum Listener {
    Tcp(TcpListener),
    Unix(UnixListener, PathBuf, u64),
}

impl Listener {
    async fn bind(uds: Option<PathBuf>) -> Result<Self> {
        if let Some(path) = uds {
            // This process serves only this socket. No window with a public mode.
            nix::sys::stat::umask(nix::sys::stat::Mode::from_bits_truncate(0o177));
            let socket = UnixListener::bind(&path)?;
            let ino = path.symlink_metadata()?.ino();
            let listener = Self::Unix(socket, path.clone(), ino);
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
            Ok(listener)
        } else {
            Ok(Self::Tcp(TcpListener::bind(("127.0.0.1", 0)).await?))
        }
    }

    fn port(&self) -> Result<u16> {
        Ok(match self {
            Self::Tcp(socket) => socket.local_addr()?.port(),
            Self::Unix(..) => 0,
        })
    }

    async fn accept(&self, cfg: Arc<Config>) -> Result {
        match self {
            Self::Tcp(socket) => tokio::spawn(proxy::serve(socket.accept().await?.0, cfg)),
            Self::Unix(socket, ..) => tokio::spawn(proxy::serve(socket.accept().await?.0, cfg)),
        };
        Ok(())
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let Self::Unix(_, path, ino) = self
            && path.symlink_metadata().is_ok_and(|m| m.ino() == *ino)
        {
            let _ = std::fs::remove_file(path);
        }
    }
}
