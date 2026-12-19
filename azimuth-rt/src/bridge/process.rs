//! Keep a process group alive only for the lifetime of its leader or parent.
//! bwrap's private PID namespace covers even descendants that create a session.

use crate::Result;
use nix::errno::Errno;
use nix::sys::prctl::set_pdeathsig;
use nix::sys::signal::{Signal, killpg};
use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid};
use nix::unistd::{Pid, getppid};
use std::ffi::OsString;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::Command;
use tokio::signal::unix::{SignalKind, signal};

pub(super) async fn supervise(parent: Pid, command: &OsString, args: &[OsString]) -> Result<i32> {
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut hangup = signal(SignalKind::hangup())?;
    let mut changed = signal(SignalKind::child())?;
    set_pdeathsig(Signal::SIGTERM)?;
    // Death before prctl does not generate a signal.
    if getppid() != parent {
        return Err("socket-bridge parent exited during startup".into());
    }

    let mut child = Command::new(command).args(args).process_group(0).spawn()?;
    let group = Pid::from_raw(child.id() as i32);
    let outcome = tokio::select! {
        result = exited(group, &mut changed) => result,
        _ = term.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
        _ = hangup.recv() => Ok(()),
    };
    // The unreaped leader pins the PGID until after the last group signal.
    let cleanup = killpg(group, Signal::SIGKILL);
    let status = child.wait()?;
    if let Err(error) = cleanup
        && error != Errno::ESRCH
    {
        return Err(error.into());
    }
    outcome?;
    // Python's sys.exit(process.returncode) passes a negative signal number.
    Ok(status.code().unwrap_or_else(|| -status.signal().unwrap()))
}

async fn exited(pid: Pid, changed: &mut tokio::signal::unix::Signal) -> Result {
    let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT;
    loop {
        match waitid(Id::Pid(pid), flags) {
            Ok(WaitStatus::StillAlive) => {
                changed.recv().await;
            }
            Err(Errno::EINTR) => continue,
            Err(error) => return Err(error.into()),
            Ok(_) => return Ok(()),
        }
    }
}
