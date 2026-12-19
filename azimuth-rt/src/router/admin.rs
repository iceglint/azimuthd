//! Authorize on the actual listener and live token file, not forwarded headers.
use super::{
    Route, Router,
    proxy::{Reply, json_reply},
};
use constant_time_eq::constant_time_eq;
use http_body_util::BodyExt;
use hyper::{
    Method, Request,
    body::Incoming,
    header::{CONTENT_LENGTH, TRANSFER_ENCODING},
};
use nix::{libc, unistd::geteuid};
use serde_json::{Value, json};
use std::{
    fs::OpenOptions,
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    rc::Rc,
};
use tokio::task::{self, JoinSet};

impl Router {
    fn health(&self) -> Value {
        let mut routes = json!({});
        for (name, listener) in self.listeners.borrow().iter() {
            let r = &listener.route;
            let spec = r.spec.borrow();
            if spec.protocol != "management" {
                routes[name] = json!({"state":r.state(),"active":r.active.get(),"held":r.held.get(),"upstream":spec.upstream});
            }
        }
        json!({"ok":true,"pid":std::process::id(),"routes":routes})
    }

    fn authorized(&self, route: &Route, local: bool, token: &[u8]) -> bool {
        if !local
            || (route.spec.borrow().protocol != "management"
                && self
                    .listeners
                    .borrow()
                    .values()
                    .any(|l| l.route.spec.borrow().protocol == "management"))
        {
            return false;
        }
        let path = self.token.borrow();
        let Some(path) = path.as_ref() else {
            return true;
        };
        // Validate the descriptor we read, even if the path rotates concurrently.
        let Ok(mut file) = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
        else {
            return false;
        };
        let Ok(meta) = file.metadata() else {
            return false;
        };
        if !meta.is_file() || meta.uid() != geteuid().as_raw() || meta.mode() & 0o477 != 0o400 {
            return false;
        }
        let mut stored = String::new();
        if file.read_to_string(&mut stored).is_err() {
            return false;
        }
        let expected = stored.trim();
        !expected.is_empty() && expected.is_ascii() && constant_time_eq(expected.as_bytes(), token)
    }

    pub async fn management(
        self: Rc<Self>,
        route: Rc<Route>,
        local: bool,
        request: Request<Incoming>,
    ) -> Reply {
        let (parts, body) = request.into_parts();
        let write = parts.method != Method::GET;
        let token = parts
            .headers
            .get("x-azimuth-admin")
            .or_else(|| parts.headers.get("x-cortex-admin"))
            .map_or(&[][..], |v| v.as_bytes());
        let denied = || json_reply(403, json!({"error":"router_admin_credential_required"}));
        if write && !self.authorized(&route, local, token) {
            return denied();
        }
        let size = parts
            .headers
            .get(CONTENT_LENGTH)
            .and_then(|s| s.to_str().ok()?.parse::<u64>().ok())
            .unwrap_or(0);
        if size > 65536 || parts.headers.contains_key(TRANSFER_ENCODING) {
            return json_reply(413, json!({"error":"router_invalid_control_body"}));
        }
        let invalid = || json_reply(400, json!({"error":"router_invalid_control_body"}));
        let Ok(data) = body.collect().await else {
            return invalid();
        };
        let payload = if size == 0 {
            json!({})
        } else {
            let Ok(value) = serde_json::from_slice::<Value>(&data.to_bytes()) else {
                return invalid();
            };
            value
        };
        let path = parts.uri.path();
        if !write && path == "/_router/health" {
            return json_reply(200, self.health());
        }
        if parts.method != Method::POST
            || !matches!(
                path,
                "/_router/reload" | "/_router/suspend" | "/_router/resume"
            )
        {
            return json_reply(404, json!({"error":"unknown_router_operation"}));
        }
        let path = path.to_owned();
        let token = token.to_owned();
        // Once a group transition begins, finish it even on client disconnect.
        task::spawn_local(async move {
            let _lock = self.changes.lock().await;
            if route.state() == "retired" || !self.authorized(&route, local, &token) {
                return denied();
            }
            if path == "/_router/reload" {
                if let Err(err) = self.reload().await {
                    eprintln!("router reload failed: {err}");
                    return json_reply(500, json!({"error":"router_reload_failed"}));
                }
            } else {
                let mut jobs = JoinSet::new();
                for (name, listener) in self.listeners.borrow().iter() {
                    let route = listener.route.clone();
                    let spec = route.spec.borrow();
                    if spec.protocol == "management"
                        || Some(spec.group.as_ref().unwrap_or(name).as_str())
                            != payload["group"].as_str()
                    {
                        continue;
                    }
                    drop(spec);
                    let suspend = path.ends_with("/suspend");
                    jobs.spawn_local(async move {
                        if suspend {
                            route.suspend().await
                        } else {
                            route.resume().await
                        }
                    });
                }
                while let Some(result) = jobs.join_next().await {
                    result.unwrap()
                }
            }
            json_reply(200, self.health())
        })
        .await
        .unwrap()
    }
}
