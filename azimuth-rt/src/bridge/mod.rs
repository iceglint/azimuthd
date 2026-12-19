//! One workspace command, two loopback listeners, no access to the host network.
//! workspace.py supplies the same scoped environment as the Python fallback.

mod process;

use crate::Result;
use std::ffi::OsString;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, UnixStream};
use tokio::time::{sleep, timeout};

pub fn run(args: Vec<OsString>) -> Result {
    let [api, gateway, command, rest @ ..] = args.as_slice() else {
        return Err("expected API_SOCKET GATEWAY_SOCKET COMMAND [ARG...]".into());
    };
    let parent = nix::unistd::getppid();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let code = runtime.block_on(async {
        // Bind both before executing anything: even the first request must work.
        listen(api.into(), 17671).await?;
        listen(gateway.into(), 17672).await?;
        process::supervise(parent, command, rest).await
    })?;
    drop(runtime); // Close pending connections before returning the tool's status.
    std::process::exit(code)
}

async fn listen(path: PathBuf, port: u16) -> Result {
    // Probe the same UDS the relay will use. A stale bind must fail at startup.
    let probe = timeout(Duration::from_secs(5), UnixStream::connect(&path)).await??;
    drop(probe);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                // Transient resource exhaustion must not spin or stop the other port.
                sleep(Duration::from_millis(100)).await;
                continue;
            };
            let path = path.clone();
            tokio::spawn(async move {
                if let Ok(mut peer) = UnixStream::connect(path).await {
                    // Bounded buffers, no shared lock. EOF shuts down only the
                    // opposite writer; the response may arrive after client FIN.
                    let _ = copy_bidirectional(&mut client, &mut peer).await;
                }
            });
        }
    });
    Ok(())
}
