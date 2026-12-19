//! The FIFO lock orders only connection admission. Once admitted, a request
//! owns an Active guard, never a timeout or a lock across the upload.
use super::{Spec, proxy};
use serde_json::Value;
use std::{
    cell::{Cell, RefCell},
    fs, io,
    os::unix::fs::{FileTypeExt, MetadataExt},
    rc::Rc,
    time::Duration,
};
use tokio::{
    net::UnixStream,
    sync::{Mutex, watch},
    task,
    time::{self, Instant},
};

type SocketId = (u64, u64);

#[derive(Clone)]
struct Identity {
    pid: Option<Value>,
    socket: Option<SocketId>,
}

impl Identity {
    fn replaces(&self, old: &Self) -> bool {
        // A missing PID isn't a changed PID. Compare like with like, and
        // prefer a reported process over the inode of a rebound socket.
        match (&self.pid, &old.pid) {
            (Some(new), Some(previous)) => new != previous,
            _ => matches!((self.socket, old.socket), (Some(a), Some(b)) if a != b),
        }
    }
}

#[derive(Clone)]
enum Old {
    Known(Identity),
    Unknown(Option<SocketId>),
}

#[derive(Clone)]
enum Phase {
    Active,
    Sampling,
    Suspended(Old, Option<Instant>),
    Recovering(Instant),
    Retired,
}

pub(super) struct Route {
    pub spec: RefCell<Spec>,
    phase: watch::Sender<Phase>,
    queue: Mutex<()>,
    pub active: Cell<usize>,
    pub held: Cell<usize>,
}

pub(super) struct Active(Rc<Route>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.active.set(self.0.active.get() - 1)
    }
}

struct Held<'a>(&'a Cell<usize>);
impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1)
    }
}

impl Route {
    pub fn new(spec: Spec) -> Rc<Self> {
        let route = Rc::new(Self {
            spec: RefCell::new(spec),
            phase: watch::Sender::new(Phase::Active),
            queue: Mutex::new(()),
            active: Cell::new(0),
            held: Cell::new(0),
        });
        task::spawn_local(route.clone().monitor());
        route
    }

    pub fn update(&self, spec: Spec) {
        if *self.spec.borrow() != spec {
            self.spec.replace(spec);
            self.phase.send_modify(|_| {}); // invalidate a pending probe/connect
        }
    }

    pub fn retire(&self) {
        self.phase.send_replace(Phase::Retired);
    }

    pub async fn retired(&self) {
        let mut phase = self.phase.subscribe();
        let _ = phase.wait_for(|p| matches!(p, Phase::Retired)).await;
    }

    pub fn state(&self) -> &'static str {
        match *self.phase.borrow() {
            Phase::Active => "active",
            Phase::Suspended(..) | Phase::Sampling => "suspended",
            Phase::Recovering(_) => "recovering",
            Phase::Retired => "retired",
        }
    }

    pub async fn connect(self: &Rc<Self>) -> io::Result<(UnixStream, Active)> {
        let mut version = self.phase.subscribe();
        self.held.set(self.held.get() + 1);
        let _held = Held(&self.held);
        let _turn = self.queue.lock().await;
        loop {
            let phase = version.borrow_and_update().clone();
            let started = match phase {
                Phase::Active => {
                    let path = self.spec.borrow().upstream.clone();
                    let result = UnixStream::connect(path).await;
                    if version.has_changed().unwrap() {
                        continue;
                    }
                    match result {
                        Ok(stream) => {
                            self.active.set(self.active.get() + 1);
                            return Ok((stream, Active(self.clone())));
                        }
                        Err(err) if stopped(&err) => self.recover(),
                        Err(err) => return Err(err),
                    }
                    continue;
                }
                Phase::Retired => return Err(io::ErrorKind::NotConnected.into()),
                Phase::Recovering(start) => Some(start),
                Phase::Suspended(_, start) => start,
                Phase::Sampling => None,
            };
            if let Some(start) = started {
                let limit = self.spec.borrow().hold_timeout.unwrap_or(30.0);
                let remaining = (limit - start.elapsed().as_secs_f64()).max(0.0);
                time::timeout(Duration::from_secs_f64(remaining), version.changed())
                    .await
                    .map_err(|_| io::ErrorKind::TimedOut)?
                    .unwrap();
            } else {
                version.changed().await.unwrap();
            }
        }
    }

    pub fn recover(&self) {
        if self.state() == "active" {
            self.phase.send_replace(Phase::Recovering(Instant::now()));
        }
    }

    pub async fn suspend(&self) {
        if self.state() == "suspended" {
            return;
        }
        self.phase.send_replace(Phase::Sampling);
        let spec = self.spec.borrow().clone();
        let socket = socket_id(&spec);
        let old = match probe(&spec).await {
            Some(identity) => Old::Known(identity),
            None => Old::Unknown(socket),
        };
        self.phase.send_replace(Phase::Suspended(old, None));
    }

    // Explicit, authenticated rollback releases exclusion, even for an old PID.
    pub async fn resume(&self) {
        self.phase.send_replace(Phase::Sampling);
        let spec = self.spec.borrow().clone();
        let next = if probe(&spec).await.is_some() {
            Phase::Active
        } else {
            Phase::Recovering(Instant::now())
        };
        self.phase.send_replace(next);
    }
    async fn monitor(self: Rc<Self>) {
        let mut version = self.phase.subscribe();
        loop {
            let phase = version.borrow_and_update().clone();
            match phase {
                Phase::Retired => return,
                Phase::Active | Phase::Sampling => {
                    version.changed().await.unwrap();
                    continue;
                }
                _ => {}
            }
            let spec = self.spec.borrow().clone();
            let next = tokio::select! {
                _=version.changed()=>continue,
                next=check(&spec,phase)=>next,
            };
            // Both branches can be ready on the same poll. A newer barrier
            // always wins over the now-stale result of the previous probe.
            if version.has_changed().unwrap() {
                continue;
            }
            if let Some(next) = next {
                self.phase.send_replace(next);
            } else {
                tokio::select! {
                    _=version.changed()=>{},
                    _=time::sleep(Duration::from_millis(100))=>{},
                }
            }
        }
    }
}

fn socket_id(spec: &Spec) -> Option<SocketId> {
    let meta = fs::metadata(&spec.upstream).ok()?;
    meta.file_type()
        .is_socket()
        .then(|| (meta.dev(), meta.ino()))
}

fn stopped(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
    )
}

async fn check(spec: &Spec, phase: Phase) -> Option<Phase> {
    if let Phase::Suspended(old, started) = phase {
        // An unavailable health endpoint does not prove that data stopped.
        // Conversely a health socket may remain up after data has stopped.
        let down = UnixStream::connect(&spec.upstream)
            .await
            .is_err_and(|e| stopped(&e));
        match old {
            Old::Unknown(socket) => {
                let current = socket_id(spec);
                if down || (current.is_some() && current != socket) {
                    return Some(Phase::Recovering(Instant::now()));
                }
                return None;
            }
            Old::Known(identity) => {
                if down {
                    return started
                        .is_none()
                        .then(|| Phase::Suspended(Old::Known(identity), Some(Instant::now())));
                }
                return probe(spec)
                    .await
                    .filter(|new| new.replaces(&identity))
                    .map(|_| Phase::Active);
            }
        }
    }
    probe(spec).await.map(|_| Phase::Active)
}

async fn probe(spec: &Spec) -> Option<Identity> {
    time::timeout(Duration::from_secs(1), async {
        let socket = socket_id(spec);
        if spec
            .health_socket
            .as_ref()
            .is_some_and(|path| path != &spec.upstream)
        {
            // Health alone could release and restart the recovery clock
            // indefinitely while the actual data listener is absent.
            UnixStream::connect(&spec.upstream).await.ok()?;
        }
        if spec.protocol == "control" && spec.health_socket.is_none() {
            UnixStream::connect(&spec.upstream).await.ok()?;
            return Some(Identity {
                pid: None,
                socket: Some(socket?),
            });
        }
        let body = proxy::health(spec).await.ok()?;
        let pid = body
            .as_object()?
            .get("pid")
            .filter(|v| !v.is_null() && *v != 0)
            .cloned();
        (pid.is_some() || socket.is_some()).then_some(Identity { pid, socket })
    })
    .await
    .ok()
    .flatten()
}
