//! A fresh, one-byte attachment check for this stdio connection only.
use nix::poll::{PollFd, PollFlags, PollTimeout, poll};
use std::{
    env, io,
    os::{fd::AsFd, unix::process::CommandExt},
    process::Command,
};
use tokio::net::{UnixListener, UnixStream};

const SOCKET: &str = "AZIMUTHD_TASK_MCP_READINESS_SOCKET";

pub(super) fn take_environment() -> io::Result<()> {
    let Some(path) = env::var_os(SOCKET) else {
        return Ok(());
    };
    // Only a direct AGY launch has this variable. Replace the same process
    // before starting Tokio; never mutate a shared environment or let a
    // policy helper inherit the attachment address.
    let mut args = env::args_os();
    let mut cmd = Command::new("/proc/self/exe");
    cmd.arg0(args.next().unwrap()).args(args).env_remove(SOCKET);
    if !path.is_empty() {
        cmd.arg("--readiness-socket").arg(path);
    }
    Err(cmd.exec())
}

pub(super) async fn accept(listener: &Option<UnixListener>) -> io::Result<UnixStream> {
    match listener {
        Some(socket) => Ok(socket.accept().await?.0),
        None => std::future::pending().await,
    }
}

pub(super) fn attest(client: UnixStream) {
    // HUP can already be visible before the reader task observes EOF.
    // Check the original descriptors, not their reopened reactor handles.
    let (input, output) = (io::stdin(), io::stdout());
    let flags = PollFlags::POLLHUP | PollFlags::POLLERR;
    let mut pipes = [
        PollFd::new(input.as_fd(), flags),
        PollFd::new(output.as_fd(), flags),
    ];
    if matches!(poll(&mut pipes, PollTimeout::ZERO), Ok(0)) {
        // A single nonblocking write. A vanished probe never stalls stdio.
        let _ = nix::unistd::write(client, b"1");
    }
}
