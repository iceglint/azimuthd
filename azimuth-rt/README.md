# Reading azimuth-rt

Start at [the launcher](../src/azimuthd/tools/process/native_runtime.py),
then [the command switch](src/main.rs). Follow one request all the way to its
last byte and then ask what happens if either peer exits first.

## Why a process?

The Python host owns configuration, grants and durable state. A native child
owns the streams it has opened. A Python generation can keep importing its
captured modules while the OS keeps an already running child on its original
executable image. No extension module is loaded, no Rust object crosses the
boundary and installing the Python wheel does not run Cargo.

The launcher probes `azimuth-rt self-check`. The first two fields identify the
program and its **IPC revision**, not the package version. Remaining fields
name supported commands. Replacing a binary invalidates the cached probe;
install by atomic rename rather than overwriting a running executable.
Use a trusted host path, not a directory where a sandbox user can write.

IPC revision **2** requires the matching host. The MCP client sends
`X-Azimuth-Task` to the pinned `/v1` API and rechecks the live grant for
executions. For each non-CONNECT ingress request, the gateway writes the
raw URI path (without query, headers or body) to a private `ingress_check`
Unix socket and shuts down its write half. The host resolves the longest
published route and checks the live grant. Only a `1` byte within two seconds
authorizes the request. Missing callbacks and failures deny access. Keep the old
executable with its own host generation until all old processes have drained.

* `AZIMUTH_RT_BACKEND=auto` (default): on Linux search absolute PATH entries,
  or use the absolute file set in `AZIMUTH_RT_PATH`. Without a binary, use
  Python. An incompatible candidate produces a warning and a Python launch.
* `AZIMUTH_RT_BACKEND=python`: skip discovery entirely.
* `AZIMUTH_RT_BACKEND=rust`: fail at selection if the command isn't supported.
  Use this when verifying a new binary. Selection happens **before** work:
  replaying a failed request on another backend could run a command twice.

## Build from source

Use stable Rust on Linux. For native development, from this directory:

```sh
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

For a standalone x86-64 Linux executable, install a musl C compiler
(`musl-tools` on Debian) as well as the Rust target. The bundled SQLite
library contains C code; installing the Rust standard library alone doesn't
give the C compiler musl headers.

```sh
rustup target add x86_64-unknown-linux-musl
CC_x86_64_unknown_linux_musl=musl-gcc cargo build --locked --release --target x86_64-unknown-linux-musl
export AZIMUTH_RT_PATH="$PWD/target/x86_64-unknown-linux-musl/release/azimuth-rt"
file "$AZIMUTH_RT_PATH"
"$AZIMUTH_RT_PATH" self-check
```

## Read the socket bridge first

Trace [workspace launch](../src/azimuthd/core/isolation/workspace.py) →
[listen and relay](src/bridge/mod.rs) → [child lifetime](src/bridge/process.rs).
The bridge does not need Python in the network namespace. The workspace
command may still need Python or other tools; their mounts are a separate
decision. The two loopback ports are local to that namespace.

Notice why the listener task owns its socket but clones a path for each
accepted connection: the next accept can run while a previous connection
is still opening its Unix socket. The accepted streams move into one task,
which borrows both mutably for the duration of
[copy_bidirectional](https://docs.rs/tokio/latest/tokio/io/fn.copy_bidirectional.html).
A slow peer applies backpressure without an unbounded queue. EOF is
directional: a client can finish sending, then wait for a response.
Dropping both sockets on the first EOF would lose that response.

Now follow the **other** lifetime, the command and its descendants.
The bridge registers signal handlers, asks Linux for a parent-death signal,
then compares the parent PID again. Without that last check, death just
before registration could be missed. The command leads a new process group.
A SIGCHLD is only a hint: `waitid(WNOWAIT)` confirms exit without reaping
the leader. Its PID cannot be reused while the bridge signals the group.
Only then does the bridge reap it. A descendant that creates a new session
can leave the group; the outer bubblewrap PID namespace handles teardown
of the whole sandbox.

To see the difference between half-close, group cleanup and namespace
teardown, run [the real bridge cases](../tests/core/test_socket_bridge.py)
on Linux with bubblewrap. Static BusyBox enables the separate no-/usr case.

## Follow a CONNECT through the gateway

[WorkspaceFilterGateway.start](../src/azimuthd/core/isolation/egress_gateway.py)
owns the subprocess. It writes one line of JSON to stdin and waits for the
bound port (zero for Unix sockets). The open pipe is a lifetime signal:
closing it ends the [accept loop](src/egress/mod.rs). Each connection owns
its streams and shares an immutable `Arc<Config>`. A host-supplied resolver
callback runs on the host over a private Unix socket; ordinary DNS runs in
the child.

1. [proxy.rs](src/egress/proxy.rs) checks for ambiguous lengths **before**
   Hyper normalizes headers. It puts prefetched bytes back in front of the
   stream. Ordinary HTTP is reframed as one request, not an open pipe to
   the first authorized server. Only CONNECT switches to raw relay.
2. [policy.rs](src/egress/policy.rs) checks the entire DNS answer set. A
   public address mixed with a private one is denied, not a list to try in
   order. This includes a synthetic `2001::1` mixed with a public record.
   In addition to the configured addresses (including NAT), each IP-based
   attempt checks the batch against current interfaces, even on fallback.
   Rust runs `getifaddrs` off the reactor; Python uses `ip -j addr`, or
   a local bind check without listening if iproute2 is absent.
   Local exceptions match the configured endpoint; the service ingress
   also checks the published path and cannot be used as a CONNECT tunnel.
3. [route.rs](src/egress/route.rs) resolves once, at the first hop that
   needs an IP. **Every direct attempt**, including fallback, uses only
   checked `SocketAddr` values. With a workspace profile, the default is
   to send a checked IP in upstream CONNECT too. This prevents a proxy
   lookup changing the destination. The HTTP Host or TLS server name still
   identifies the application.
   Set `upstream_enforces_public_dns=True` only for a controlled proxy
   that enforces its own egress policy. It receives public domain names,
   so its preferred route also works without local DNS. Local names and
   numeric addresses are never delegated for resolution. Scoped endpoints
   never use the proxy. The legacy browser launcher without a profile
   defaults to delegation; explicit True or False overrides either default.
4. The two halves of the upstream handshake run together with
   `try_join!`. The deadline covers the negotiation, not the lifetime
   of an established tunnel. Dropping the handshake future also drops its
   connection driver. Compare [the fallback and rebinding tests](../tests/core/test_egress_gateway_runtime.py).

## Follow an MCP request while another call waits

[task_mcp_command](../src/azimuthd/harnesses/common/common.py) selects the
executable before the harness filters its environment. The host materializes
the tool descriptions using the existing
[Python registration code](../src/azimuthd/core/edge/http/task_mcp.py).
A direct invocation without that catalog starts an isolated Python helper
on first use. The script and module launchers can also exec the binary,
but those entry points include a Python startup.
The host marks its Python selection with `--python-backend` so a different
child PATH cannot reverse it. The native process remembers its executable
path at startup and receives the host's backend mode in its arguments.
A later sandbox launch probes the replacement at that path even if Linux
labels the old running image as deleted. If the bridge is unavailable,
only automatic selection permits Python fallback.

* [stdio.rs](src/mcp/stdio.rs) opens harness pipes through Linux procfs
  using [Tokio's pipe API](https://docs.rs/tokio/latest/tokio/net/unix/pipe/struct.OpenOptions.html).
  Unlike a [duplicate descriptor](https://man7.org/linux/man-pages/man2/dup.2.html),
  a separate open lets Tokio use nonblocking I/O without changing the
  launcher's file status flags. Input and output tasks share one reactor.
  For regular files, terminals or inaccessible procfs, blocking I/O runs
  on separate threads. Exactly one writer emits newline-delimited frames.
* [readiness.rs](src/mcp/readiness.rs) answers AGY's per-connection probe.
  The writer publishes a flag only after flushing a nonempty tool list.
  The listener checks both pipes with poll before writing a single byte,
  and closes on input EOF **before** draining calls. A running process is
  not proof that the harness can still use it. When AGY sets the socket
  variable directly, a same-PID [exec](https://doc.rust-lang.org/std/os/unix/process/trait.CommandExt.html#tymethod.exec)
  removes it from the environment before starting the reactor or helpers.
* [mod.rs](src/mcp/mod.rs) runs each call in a Tokio `JoinSet`; replies can
  finish out of order. On input EOF the remaining calls drain before the
  output channel closes. A broken output pipe cancels the pending group
  instead, even during that drain. Python uses a task group and cancellable
  HTTP for event waits so a blocked worker cannot prolong shutdown.
  The catalog is initialized once. [schema.rs](src/mcp/schema.rs) checks the
  native calls against it, including default and optional values. For
  request bodies, a string must decode to an object before HTTP dispatch.
* [lease.rs](src/mcp/lease.rs) uses `spawn_blocking` to isolate SQLite.
  The read-only connection with `query_only` exists only inside the lookup.
  A generation-bound call also checks the recorded worker and kernel birth
  identity, since a PID can be reused. Only the task/token pair leaves the
  lookup. A reader held across a long HTTP wait would pin a WAL snapshot.
* [http.rs](src/mcp/http.rs) sends HTTP requests only to the bound origin.
  It never follows a redirect. Event waits have a longer timeout than
  ordinary calls. [binding.rs](src/mcp/binding.rs) invokes Python for
  extension tools, images, HTTPS compatibility and mount policy; those
  paths have a per-call cost, not a resident interpreter per idle session.
* [execution.rs](src/mcp/execution.rs) owns process groups and anonymous
  output files. A short `std::sync::Mutex` protects the job map; clone an
  `Arc` and release the lock before awaiting anything. Cancellation closes
  a one-shot channel. A single supervisor waits for the process and
  publishes its exit status via `watch`. The lease monitor can stop a job
  even when no client is reading. Positional reads do not share a cursor;
  a byte range that splits a UTF-8 character comes back as base64.

## Read a router cutover in three requests

Start with [the cutover test](../tests/integration/test_native_router.py):
an upload is already in progress, eight other requests arrive during a
drain, and an event stream stays open across a backend replacement.
These lifetimes need different treatment.

[daemon.py](../src/azimuthd/router/service/daemon.py) remains the launcher
and Python implementation. When selected, `execv` replaces the launcher
with `azimuth-rt router --config PATH` without changing its PID.
[mod.rs](src/router/mod.rs) runs the router in a single-threaded Tokio
`LocalSet`. A route can therefore share state through `Rc` rather than
`Arc`. A `RefCell` checks borrows at runtime: clone the configuration and
end the borrow **before** yielding, since another task can run on the
same thread. Reload stages new listeners before replacing live routes.
The route name indexes a listener; it does not own it. Renaming a fixed
endpoint with the same protocol moves the entire listener, so existing
keep-alive connections, counters and the drain barrier stay together.

1. **Upload:** [drain.rs](src/router/drain.rs) takes a FIFO async mutex
   only for admission. A successful Unix connection returns an `Active`
   guard, not the lock. The ordinary response body owns that guard and
   the connection driver. Dropping them decrements the counter and stops
   the driver, including on cancellation. A slow upload isn't subject to
   the recovery deadline. Streaming bodies are never replayed.
2. **New requests:** suspend closes admission before sampling the old
   identity. The monitor compares reported PIDs when both are available;
   otherwise it compares socket device/inode pairs, never a PID to an
   inode. If the old probe failed it looks for the socket to stop or
   change. A watch channel
   versions state changes so a stale probe cannot reopen a newer barrier.
   Planned drain time while the old backend is still running does not
   consume `hold_timeout`. Recovery does. Explicit resume also permits
   rollback to the old backend. A replayable request that lost its response
   before headers has a separate retry admission deadline: repeated green
   health probes must not reset it.
3. **Event stream:** [proxy.rs](src/router/proxy.rs) uses Hyper on both
   hops and removes [hop-by-hop headers](https://www.rfc-editor.org/rfc/rfc9110.html#section-7.6.1).
   A reconnectable SSE response releases its active guard at the headers.
   [events.rs](src/router/proxy/events.rs) passes complete events through
   a single-slot channel without waiting for the entire HTTP chunk. It
   retains only the unfinished event. On EOF that fragment is discarded
   per the [SSE parsing rules](https://html.spec.whatwg.org/multipage/server-sent-events.html#event-stream-interpretation)
   before a heartbeat can accidentally complete it. The existing response
   outlives admission timeouts: each reconnect rejoins the queue with
   backoff, while heartbeats continue even during a header wait. A non-SSE
   response, route retirement or client disconnect stops the relay.
   Only safe or request-keyed requests with a reproducible body get this
   behavior. This is not durable event replay.

Two separate trust decisions sit beside this data path.
[admin.rs](src/router/admin.rs) checks the actual connection and listener,
not client-supplied forwarding headers. It checks token permissions and
reads the token on the same descriptor, and rechecks authorization under
the changes lock. [control.rs](src/router/control.rs) uses the Unix front
socket's kernel peer credentials and captures process birth before waiting.
Core sees both the original caller record and the router's own separately
published PID and birth identity. Neither is a forwarded HTTP header.

## Check the boundary yourself

Run from the repository root with the test dependencies, bubblewrap and
the absolute `AZIMUTH_RT_PATH` configured above. No external service or
model account is needed for these cases.

```sh
for backend in python rust; do
  export AZIMUTH_RT_BACKEND="$backend" PYTHONPATH="$PWD/src"
  python -m pytest tests/tools/test_native_runtime.py tests/core/test_socket_bridge.py \
    tests/core/test_egress_gateway_runtime.py tests/integration/test_mcp_transport.py \
    tests/integration/test_native_router.py
  python tests/integration/mcp_startup_probe.py --rounds 20
done
```

[The transport tests](../tests/integration/test_mcp_transport.py) hold an
HTTP call open, truncate the WAL and check concurrent reply IDs. The
[startup probe](../tests/integration/mcp_startup_probe.py) separates host
command preparation from spawning a new process through initialize and
tools/list. It does not clear the OS page cache. Compare the distribution,
not just the best run. Linux scheduler stats show CPU and time waiting to run.
The waiting times of different threads can overlap; do not add them to the
client's elapsed time.
