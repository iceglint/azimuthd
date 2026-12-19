//! Newline JSON-RPC: one independent reader, concurrent calls, one writer.
//! Only the host supplies the binding and tool catalog; messages cannot edit it.
mod binding;
mod execution;
mod http;
mod lease;
mod readiness;
mod schema;
mod stdio;
use crate::Result;
use binding::Binding;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{sync::OnceCell, task::JoinSet};

struct Server {
    binding: Binding,
    tools: OnceCell<Vec<Value>>,
    jobs: Arc<execution::Jobs>,
}

pub fn run(args: Vec<OsString>) -> Result {
    if matches!(args.first().and_then(|s| s.to_str()), Some("--help" | "-h")) {
        println!(
            "mcp-stdio --database FILE --session ID --api-url ORIGIN [--exposure JSON] [--generation ID] [--python PATH] [--launcher SCRIPT]"
        );
        return Ok(());
    }
    readiness::take_environment()?;
    let (binding, tools) = Binding::parse(args)?;
    let server = Arc::new(Server {
        binding,
        tools,
        jobs: Arc::default(),
    });
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(4)
        .build()?
        .block_on(async {
            use tokio::signal::unix::{SignalKind, signal};
            let mut term = signal(SignalKind::terminate())?;
            let mut interrupt = signal(SignalKind::interrupt())?;
            let result = tokio::select! {
                result=serve(server.clone())=>result,
                _=term.recv()=>Ok(()),
                _=interrupt.recv()=>Ok(()),
            };
            server.jobs.close().await;
            result
        })
}

async fn serve(server: Arc<Server>) -> Result {
    let mut listener = server
        .binding
        .readiness
        .as_ref()
        .map(tokio::net::UnixListener::bind)
        .transpose()?;
    let listed = Arc::new(AtomicBool::new(false));
    let mut input = stdio::reader();
    let (sender, mut done) = stdio::writer(listed.clone());
    let mut output = Some(sender);
    let mut calls = JoinSet::new();
    loop {
        tokio::select! {
            client = readiness::accept(&listener) => {
                let client = client?;
                if listed.load(Ordering::Acquire) && !input.is_closed() {
                    readiness::attest(client);
                }
            }
            result = &mut done => {
                result??;
                return Ok(());
            }
            Some(result) = calls.join_next(), if !calls.is_empty() => result?,
            line = input.recv(), if output.is_some() => {
                // EOF gives the last pending call ownership of closing stdout.
                // Keep selecting on the writer: a broken pipe cancels even a long wait.
                let Some(line) = line else {
                    listener = None;
                    output = None;
                    continue;
                };
                let server = server.clone();
                let output = output.as_ref().unwrap().clone();
                calls.spawn(async move {
                    if let Some(response) = server.dispatch(&line).await {
                        let _ = output.send(response).await;
                    }
                });
            }
        }
    }
}

impl Server {
    async fn dispatch(&self, line: &[u8]) -> Option<Value> {
        let Ok(msg) = serde_json::from_slice::<Value>(line) else {
            return Some(error(&Value::Null, -32700, "Parse error"));
        };
        let id = &msg["id"];
        if msg["jsonrpc"] != "2.0" || !msg["method"].is_string() {
            return Some(error(id, -32600, "Invalid Request"));
        }
        msg.get("id")?;
        let empty = json!({});
        let params = msg.get("params").unwrap_or(&empty);
        if !params.is_object() {
            return Some(error(id, -32602, "Invalid params"));
        }
        let result = match msg["method"].as_str()? {
            "ping" => json!({}),
            "initialize" => {
                let supported = ["2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"];
                let version = params["protocolVersion"]
                    .as_str()
                    .filter(|v| supported.contains(v))
                    .unwrap_or("2025-11-25");
                json!({"protocolVersion":version,"capabilities":{"tools":{}},
                    "serverInfo":{"name":"cortex_task","version":"1.0"}})
            }
            "tools/list" => match self.catalog().await {
                Ok(tools) => json!({"tools":tools}),
                Err(e) => return Some(error(id, -32603, &e.to_string())),
            },
            "tools/call" => self
                .call(params)
                .await
                .unwrap_or_else(|e| text(e.to_string(), true)),
            _ => return Some(error(id, -32601, "Method not found")),
        };
        Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
    }

    async fn catalog(&self) -> Result<&Vec<Value>> {
        self.tools
            .get_or_try_init(|| async {
                Ok(serde_json::from_value(
                    self.binding.worker("list", Value::Null).await?,
                )?)
            })
            .await
    }

    async fn call(&self, params: &Value) -> Result<Value> {
        let name = params.get("name").ok_or("'name'")?;
        let tool = self
            .catalog()
            .await?
            .iter()
            .find(|t| t["name"] == *name)
            .ok_or_else(|| format!("'{}'", name.as_str().unwrap_or_default()))?;
        let binding = &self.binding;
        let name = name.as_str().ok_or("'name'")?;
        // Keep installed extension semantics (including TLS) in the same
        // Python policy code. No resident interpreter per session.
        if name == "workspace_exec" && binding.exposure.is_some() {
            return self
                .jobs
                .call(binding, &schema::arguments(tool, params)?)
                .await;
        }
        if binding.origin.scheme_str() == Some("http") {
            match name {
                "request" => {
                    let mut args = schema::arguments(tool, params)?;
                    if let Some(encoded) = args["body"].as_str() {
                        let decoded: Value = serde_json::from_str(encoded)?;
                        if !decoded.is_object() {
                            return Err("body must encode a JSON object".into());
                        }
                        args["body"] = decoded;
                    }
                    return binding
                        .request(
                            args["method"].as_str().unwrap(),
                            args["path"].as_str().unwrap(),
                            &args["body"],
                        )
                        .await;
                }
                "help" => {
                    let args = schema::arguments(tool, params)?;
                    let path = format!("/v1/help?topic={}", args["topic"].as_str().unwrap());
                    return binding.request("GET", &path, &Value::Null).await;
                }
                "preference_read" => {
                    return binding
                        .request(
                            "POST",
                            "/v1/preferences/read",
                            &schema::arguments(tool, params)?,
                        )
                        .await;
                }
                _ => {}
            }
        }
        let owner = binding.owner().await?;
        binding
            .worker("call", json!({"owner":owner,"params":params}))
            .await
    }
}

fn text(value: String, failed: bool) -> Value {
    json!({"content":[{"type":"text","text":value}],"isError":failed})
}
fn error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}
