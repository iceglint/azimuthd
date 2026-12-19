//! Host launch contract and isolated, one-shot calls to Python policy.
use crate::Result;
use hyper::Uri;
use serde_json::Value;
use std::{env, ffi::OsString, path::PathBuf, process::Stdio};
use tokio::{io::AsyncWriteExt, process::Command, sync::OnceCell};

#[derive(Clone)]
pub struct Binding {
    pub database: PathBuf,
    pub session: String,
    pub generation: Option<String>,
    pub origin: Uri,
    pub exposure: Option<String>,
    pub readiness: Option<PathBuf>,
    python: OsString,
    launcher: Option<OsString>,
    runtime: PathBuf,
    bridge_backend: OsString,
}

impl Binding {
    pub fn parse(args: Vec<OsString>) -> Result<(Self, OnceCell<Vec<Value>>)> {
        let mut args = args.into_iter();
        let (mut database, mut session, mut origin, mut generation, mut exposure) =
            (None, None, None, None, None);
        let mut python = OsString::from("python3");
        let mut launcher = None;
        let mut readiness = None;
        let mut bridge_backend = env::var_os("AZIMUTH_RT_BACKEND").unwrap_or_else(|| "auto".into());
        let tools = OnceCell::new();
        while let Some(flag) = args.next() {
            let value = args.next().ok_or("missing mcp-stdio argument")?;
            let string = || value.to_str().ok_or("expected UTF-8").map(str::to_owned);
            match flag.to_str() {
                Some("--python") => python = value,
                Some("--launcher") => launcher = Some(value),
                Some("--readiness-socket") => readiness = Some(PathBuf::from(value)),
                Some("--bridge-backend") => bridge_backend = value,
                Some("--database") => database = Some(PathBuf::from(value)),
                Some("--session") => session = Some(string()?),
                Some("--api-url") => origin = Some(string()?.trim_end_matches('/').parse::<Uri>()?),
                Some("--generation") => generation = Some(string()?),
                Some("--exposure") => exposure = Some(string()?),
                Some("--tools") => tools.set(serde_json::from_str(&string()?)?)?,
                _ => return Err("unknown mcp-stdio argument".into()),
            }
        }
        let origin = origin.ok_or("--api-url required")?;
        if !matches!(origin.scheme_str(), Some("http" | "https"))
            || origin.host().is_none()
            || origin.authority().is_some_and(|a| a.as_str().contains('@'))
            || origin.query().is_some()
        {
            return Err("invalid task API origin".into());
        }
        Ok((
            Self {
                database: database.ok_or("--database required")?,
                session: session.ok_or("--session required")?,
                generation,
                origin,
                exposure,
                readiness,
                python,
                launcher,
                // After atomic replacement, /proc/self/exe can end in
                // " (deleted)". Remember the launch path while it is live.
                runtime: env::current_exe()?,
                bridge_backend,
            },
            tools,
        ))
    }

    pub fn command(&self, operation: &str) -> Result<Command> {
        let mut cmd = Command::new(&self.python);
        cmd.kill_on_drop(true).args(["-I", "-B"]);
        if let Some(path) = &self.launcher {
            cmd.arg(path);
        } else {
            cmd.args(["-m", "azimuthd.core.edge.http.task_mcp"]);
        }
        cmd.args(["--native-worker", operation, "--database"])
            .arg(&self.database)
            .args([
                "--session",
                &self.session,
                "--api-url",
                &self.origin.to_string(),
            ]);
        if let Some(g) = &self.generation {
            cmd.args(["--generation", g]);
        }
        if let Some(scope) = &self.exposure {
            cmd.args(["--exposure", scope]);
        }
        // The harness can sanitize PATH and backend variables. Preserve this
        // host's runtime identity for nested socket bridges.
        cmd.env("AZIMUTH_RT_PATH", &self.runtime)
            .env("AZIMUTH_RT_BACKEND", &self.bridge_backend);
        Ok(cmd)
    }

    pub async fn worker(&self, operation: &str, payload: Value) -> Result<Value> {
        let mut child = self
            .command(operation)?
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(&serde_json::to_vec(&payload)?).await?;
        drop(stdin);
        let output = child.wait_with_output().await?;
        if !output.status.success() {
            return Err("task policy helper failed".into());
        }
        Ok(serde_json::from_slice(&output.stdout)?)
    }
}
