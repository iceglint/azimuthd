//! One event loop owns listeners and route state. Never keep a RefCell borrow
//! across an await: only admission and configuration changes need FIFO locks.
mod admin;
mod control;
mod drain;
mod proxy;

use crate::Result;
use drain::Route;
use serde::Deserialize;
use std::{
    cell::RefCell,
    collections::HashMap,
    ffi::OsString,
    fs, io,
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::PathBuf,
    rc::Rc,
    time::{Duration, SystemTime},
};
use tokio::{
    net::{TcpListener, UnixListener, UnixStream},
    signal::unix::{SignalKind, signal},
    sync::Mutex,
    task::{self, JoinHandle, LocalSet},
    time,
};

pub fn run(args: Vec<OsString>) -> Result {
    if matches!(args.as_slice(), [opt] if opt=="--help" || opt=="-h") {
        println!("azimuth-rt router --config PATH");
        return Ok(());
    }
    let [opt, path] = args.as_slice() else {
        return Err("expected --config PATH".into());
    };
    if opt != "--config" {
        return Err("expected --config PATH".into());
    }
    // The control listener must already be private at bind, before chmod.
    nix::sys::stat::umask(nix::sys::stat::Mode::from_bits_truncate(0o077));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    LocalSet::new().block_on(&runtime, serve(path.into()))
}

#[derive(Deserialize)]
struct Config {
    routes: HashMap<String, Spec>,
    admin_token_file: Option<PathBuf>,
    pid_file: Option<PathBuf>,
}

#[derive(Clone, Deserialize, PartialEq, Eq, Hash)]
#[serde(untagged)]
enum Address {
    Unix(PathBuf),
    Tcp(String, u16),
}

#[derive(Clone, Deserialize, PartialEq)]
struct Spec {
    listen: Address,
    #[serde(default)]
    protocol: String,
    #[serde(default)]
    upstream: PathBuf,
    group: Option<String>,
    health_socket: Option<PathBuf>,
    health_path: Option<String>,
    hold_timeout: Option<f64>,
}

struct Router {
    path: PathBuf,
    changes: Mutex<()>,
    listeners: RefCell<HashMap<String, Listener>>,
    token: RefCell<Option<PathBuf>>,
    modified: RefCell<Option<SystemTime>>,
}

struct Listener {
    route: Rc<Route>,
    socket: Rc<Socket>,
    accept: JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.accept.abort();
        self.route.retire();
    }
}

async fn serve(path: PathBuf) -> Result {
    let router = Rc::new(Router {
        path,
        changes: Mutex::new(()),
        listeners: RefCell::default(),
        token: RefCell::default(),
        modified: RefCell::default(),
    });
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut reload = signal(SignalKind::hangup())?;
    router.reload().await?;
    loop {
        tokio::select! {
            _=term.recv()=>return Ok(()),
            _=interrupt.recv()=>return Ok(()),
            _=reload.recv()=>{},
            _=time::sleep(Duration::from_millis(500))=>{
                if fs::metadata(&router.path).and_then(|m|m.modified()).ok()==*router.modified.borrow() {continue}
            }
        }
        let _lock = router.changes.lock().await;
        if let Err(err) = router.reload().await {
            eprintln!("router reload failed: {err}")
        }
    }
}

impl Router {
    async fn reload(self: &Rc<Self>) -> Result {
        let file = fs::File::open(&self.path)?;
        let modified = file.metadata()?.modified()?;
        let config: Config = serde_json::from_reader(file)?;
        let token = config
            .admin_token_file
            .filter(|p| !p.as_os_str().is_empty());
        // Stage new sockets before publishing any changes. A bad replacement
        // must not dismantle the previous admin endpoint or its policy.
        let mut pending = Vec::new();
        let mut addresses = std::collections::HashSet::new();
        for (name, spec) in &config.routes {
            if spec.protocol == "management" {
                if token.is_none() {
                    return Err("Router management listeners require admin_token_file".into());
                }
            } else if spec.upstream.as_os_str().is_empty() {
                return Err("missing upstream".into());
            }
            if spec.protocol == "control" && !matches!(spec.listen, Address::Unix(_)) {
                return Err("control requires UDS".into());
            }
            // Renaming or swapping routes keeps the same bound sockets. A
            // protocol change must not reinterpret an old keep-alive client.
            let ephemeral = matches!(spec.listen, Address::Tcp(_, 0));
            if !ephemeral && !addresses.insert(&spec.listen) {
                return Err("duplicate router listener".into());
            }
            let reused = self.listeners.borrow().iter().find_map(|(key, listener)| {
                let old = listener.route.spec.borrow();
                (old.listen == spec.listen && (!ephemeral || key == name)).then(|| {
                    let owner = (old.protocol == spec.protocol).then(|| key.clone());
                    (owner, listener.socket.clone())
                })
            });
            let (owner, socket) = match reused {
                Some(pair) => pair,
                None => (None, Rc::new(Socket::bind(&spec.listen).await?)),
            };
            pending.push((name, spec, owner, socket));
        }
        control::publish(
            config
                .pid_file
                .unwrap_or_else(|| self.path.with_file_name("router-pid.json")),
        )?;
        let mut listeners = self.listeners.borrow_mut();
        // A name is a lookup key, not the lifetime of a drain. Move whole
        // listeners from the previous map so even swaps keep the same Route.
        let mut previous = std::mem::take(&mut *listeners);
        for (name, spec, owner, socket) in pending {
            let listener = if let Some(key) = owner {
                let listener = previous.remove(&key).unwrap();
                listener.route.update(spec.clone());
                listener
            } else {
                let route = Route::new(spec.clone());
                let accept = task::spawn_local(socket.clone().listen(self.clone(), route.clone()));
                Listener {
                    route,
                    socket,
                    accept,
                }
            };
            listeners.insert(name.clone(), listener);
        }
        self.token.replace(token);
        self.modified.replace(Some(modified));
        Ok(())
    }
}
enum Socket {
    Unix(UnixListener),
    Tcp(TcpListener),
}

impl Socket {
    async fn bind(address: &Address) -> Result<Self> {
        let path = match address {
            Address::Unix(path) => path,
            Address::Tcp(host, port) => {
                return Ok(Self::Tcp(TcpListener::bind((host.as_str(), *port)).await?));
            }
        };
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?
        }
        if fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_socket()) {
            match UnixStream::connect(path).await {
                Ok(_) => return Err(format!("active router listener: {}", path.display()).into()),
                Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => fs::remove_file(path)?,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        let socket = UnixListener::bind(path)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        Ok(Self::Unix(socket))
    }

    async fn listen(self: Rc<Self>, router: Rc<Router>, route: Rc<Route>) {
        loop {
            let router = router.clone();
            let route = route.clone();
            let error = match &*self {
                Self::Tcp(listener) => match listener.accept().await {
                    Ok((stream, peer)) => {
                        let _ = stream.set_nodelay(true);
                        task::spawn_local(proxy::serve(
                            stream,
                            router,
                            route,
                            peer.ip().is_loopback(),
                        ));
                        continue;
                    }
                    Err(e) => e,
                },
                Self::Unix(listener) => match listener.accept().await {
                    Ok((stream, _)) => {
                        if route.spec.borrow().protocol == "control" {
                            task::spawn_local(control::relay(stream, route));
                        } else {
                            task::spawn_local(proxy::serve(stream, router, route, true));
                        }
                        continue;
                    }
                    Err(e) => e,
                },
            };
            eprintln!("router accept: {error}");
            time::sleep(Duration::from_millis(100)).await;
        }
    }
}
