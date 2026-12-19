//! Rust owns the process group and anonymous output files. A short-lived
//! policy helper compiles the existing mount grants, then execs bwrap in place.
use super::{Binding, lease::Owner};
use crate::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs::File,
    io::Read,
    os::{
        fd::OwnedFd,
        unix::{fs::FileExt, process::ExitStatusExt},
    },
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    process::Child,
    sync::{oneshot, watch},
    time::{sleep, timeout},
};

const ENDED: &str = "Workspace execution authority has ended";
#[derive(Default)]
pub struct Jobs(Mutex<HashMap<String, Arc<Job>>>);

struct Job {
    owner: Owner,
    cancel: Mutex<Option<oneshot::Sender<()>>>,
    exit: watch::Receiver<Option<i32>>,
    streams: [File; 2],
}

impl Jobs {
    pub async fn call(self: &Arc<Self>, binding: &Binding, args: &Value) -> Result<Value> {
        let start = !args["argv"].is_null();
        let cancel = args["cancel"] == true;
        if start == !args["exec_id"].is_null() || (cancel && start) {
            return Err("Provide argv to start or exec_id to continue or cancel".into());
        }
        let owner = binding.owner().await?;
        let wait = args["wait_seconds"].as_f64().unwrap_or(20.);
        let limit = args["read_bytes"].as_u64().unwrap_or(0);
        let offsets = [
            args["stdout_offset"].as_u64(),
            args["stderr_offset"].as_u64(),
        ];
        let valid = offsets.iter().all(Option::is_some) && (1..=65536).contains(&limit);
        let (key, job) = if start {
            let argv = args["argv"]
                .as_array()
                .ok_or("expected a workspace command")?;
            if argv.is_empty()
                || argv
                    .iter()
                    .any(|a| a.as_str().is_none_or(|s| s.contains('\0')))
            {
                return Err("expected a workspace command".into());
            }
            if wait < 0. || !valid {
                return Err("invalid wait time or output range".into());
            }
            if !binding.authorized(&owner).await {
                return Err(ENDED.into());
            }
            self.start(binding, owner, &args["argv"]).await?
        } else {
            let key = args["exec_id"].as_str().unwrap_or_default().to_owned();
            let job = self
                .0
                .lock()
                .unwrap()
                .get(&key)
                .filter(|j| j.owner == owner)
                .cloned()
                .ok_or("Unknown workspace execution in this task")?;
            if wait < 0. {
                return Err("wait_seconds must be finite and nonnegative".into());
            }
            if !valid {
                return Err(
                    "Expected nonnegative offsets and a read_bytes value from 1 to 65536".into(),
                );
            }
            (key, job)
        };
        if cancel {
            job.stop().await;
        } else if wait > 0. {
            let _ = timeout(Duration::from_secs_f64(wait.min(30.)), job.wait()).await;
        }
        if !binding.authorized(&job.owner).await || !self.0.lock().unwrap().contains_key(&key) {
            self.0.lock().unwrap().remove(&key);
            job.stop().await;
            return Err(ENDED.into());
        }
        let exit = *job.exit.borrow();
        let mut result = json!({"exec_id":key,"exit_code":exit,
            "state":if exit.is_some() {"completed"} else {"running"}});
        for ((name, file), offset) in ["stdout", "stderr"]
            .into_iter()
            .zip(&job.streams)
            .zip(offsets)
        {
            read(&mut result, name, file, offset.unwrap(), limit)?;
        }
        Ok(super::text(
            result.to_string(),
            !cancel && exit.is_some_and(|code| code != 0),
        ))
    }

    async fn start(
        self: &Arc<Self>,
        binding: &Binding,
        owner: Owner,
        argv: &Value,
    ) -> Result<(String, Arc<Job>)> {
        let mut random = [0u8; 16];
        File::open("/dev/urandom")?.read_exact(&mut random)?;
        let key = format!("{:032x}", u128::from_be_bytes(random));
        let streams = [tempfile::tempfile()?, tempfile::tempfile()?];
        let (mut control, stdin) = UnixStream::pair()?;
        let stdin = stdin.into_std()?;
        stdin.set_nonblocking(false)?;
        let child = binding
            .command("exec")?
            .process_group(0)
            .stdin(Stdio::from(OwnedFd::from(stdin)))
            .stdout(streams[0].try_clone()?)
            .stderr(streams[1].try_clone()?)
            .spawn()?;
        let (cancel, stop) = oneshot::channel();
        let (status, exit) = watch::channel(None);
        tokio::spawn(supervise(child, stop, status));
        let job = Arc::new(Job {
            owner,
            cancel: Mutex::new(Some(cancel)),
            exit,
            streams,
        });
        control
            .write_all(&serde_json::to_vec(
                &json!({"owner":job.owner,"argv":argv}),
            )?)
            .await?;
        control.shutdown().await?;
        let mut error = String::new();
        control.read_to_string(&mut error).await?;
        if !error.is_empty() {
            return Err(error.into());
        }
        self.0.lock().unwrap().insert(key.clone(), job.clone());
        let jobs = Arc::downgrade(self);
        let binding = binding.clone();
        let id = key.clone();
        let monitor = Arc::downgrade(&job);
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_secs(1)).await;
                let Some(job) = monitor.upgrade() else { break };
                if !binding.authorized(&job.owner).await {
                    job.stop().await;
                    if let Some(jobs) = jobs.upgrade() {
                        jobs.0.lock().unwrap().remove(&id);
                    }
                    break;
                }
            }
        });
        Ok((key, job))
    }

    pub async fn close(&self) {
        let jobs = std::mem::take(&mut *self.0.lock().unwrap());
        for job in jobs.values() {
            job.stop().await;
        }
    }
}

impl Job {
    async fn wait(&self) {
        let mut exit = self.exit.clone();
        let _ = exit.wait_for(Option::is_some).await;
    }
    async fn stop(&self) {
        // Closing the channel also requests cancellation on early errors.
        self.cancel.lock().unwrap().take();
        self.wait().await;
    }
}

// Exactly one waiter reaps the child. Cancellation cannot race PID reuse:
// the group is signalled only before wait() consumes the exit status.
async fn supervise(
    mut child: Child,
    stop: oneshot::Receiver<()>,
    status: watch::Sender<Option<i32>>,
) {
    let result = tokio::select! {
        exit=child.wait()=>exit,
        _=stop=>{
            if let Some(pid)=child.id(){
                let _=killpg(Pid::from_raw(pid as i32),Signal::SIGKILL);
            }
            child.wait().await
        }
    };
    if let Ok(s) = result {
        status.send_replace(Some(s.code().unwrap_or_else(|| -s.signal().unwrap_or(1))));
    }
}

fn read(result: &mut Value, name: &str, file: &File, start: u64, limit: u64) -> Result {
    let size = file.metadata()?.len();
    let mut bytes = vec![0; limit.min(size.saturating_sub(start)) as usize];
    let n = file.read_at(&mut bytes, start)?;
    bytes.truncate(n);
    let (content, encoding) = match String::from_utf8(bytes) {
        Ok(text) => (text, "utf-8"),
        Err(e) => (STANDARD.encode(e.as_bytes()), "base64"),
    };
    let end = start + n as u64;
    result[name] = json!(content);
    result[format!("{name}_range")] = json!({"start":start,"end":end,"total_bytes":size,
        "encoding":encoding,"truncated":start!=0 || end<size});
    Ok(())
}
