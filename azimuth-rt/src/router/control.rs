//! Kernel identity is captured on the front socket, before any drain wait.
//! Core authenticates this router separately with the atomic PID/birth file.
use super::{Result, Route};
use nix::unistd::geteuid;
use serde_json::json;
use std::{fs, io::Write, os::unix::fs::OpenOptionsExt, path::PathBuf, process, rc::Rc};
use tokio::{
    io::{self, AsyncWriteExt},
    net::UnixStream,
};

fn birth(pid: u32) -> Result<String> {
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    let stat = fs::read(format!("/proc/{pid}/stat"))?;
    // comm may contain spaces, ')' and arbitrary bytes.
    let tail = stat
        .rsplit(|b| *b == b')')
        .next()
        .ok_or("missing process stat")?;
    let start = std::str::from_utf8(tail)?
        .split_whitespace()
        .nth(19)
        .ok_or("missing start time")?;
    Ok(format!("{}:{start}", boot.trim()))
}

pub(super) fn publish(path: PathBuf) -> Result {
    let pid = process::id();
    let record = json!({"pid":pid,"birth":birth(pid)?});
    let temp = path.with_extension(format!("tmp.{pid}"));
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&temp)?;
    if let Err(e) = write!(file, "{record}").and_then(|_| fs::rename(&temp, path)) {
        let _ = fs::remove_file(temp);
        return Err(e.into());
    }
    Ok(())
}

pub(super) async fn relay(mut front: UnixStream, route: Rc<Route>) -> Result {
    let peer = front.peer_cred()?;
    if peer.uid() != geteuid().as_raw() {
        return Ok(());
    }
    let pid = u32::try_from(peer.pid().ok_or("missing peer PID")?)?;
    let record = json!({"_cortex_router_peer":{
        "pid":pid,"uid":peer.uid(),"gid":peer.gid(),"birth":birth(pid)?
    }});
    let (mut back, _active) = route.connect().await?;
    back.write_all(format!("{record}\n").as_bytes()).await?;
    // Control is a request/reply protocol. The backend closes after replying;
    // do not wait for a second EOF from a client still reading that response.
    let (mut request, mut response) = front.split();
    let (mut reader, mut writer) = back.split();
    let download = io::copy(&mut reader, &mut response);
    tokio::pin!(download);
    tokio::select! {
        result=&mut download=>{result?;},
        result=io::copy(&mut request,&mut writer)=>{
            result?;
            writer.shutdown().await?;
            download.await?;
        }
    }
    Ok(())
}
