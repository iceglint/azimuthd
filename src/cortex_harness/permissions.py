from pathlib import Path
from typing import Any, Callable, Iterable
from urllib.parse import urlparse
import ipaddress
import json
import os
import shlex
import socket
import subprocess
import urllib.request

_CGNAT_NET = ipaddress.ip_network("100.64.0.0/10")
_BENCHMARK_NET = ipaddress.ip_network("198.18.0.0/15")
_TEREDO_GFW_BOGON = (
    ipaddress.IPv4Address("0.0.0.0"),
    ipaddress.IPv4Address("255.255.255.254"),
)
_CACHED_HOST_SELF_IPS: frozenset[str] | None = None


def reset_host_self_ips_cache() -> None:
    """Clear cached host self-IP discovery (used by tests or config reload)."""
    global _CACHED_HOST_SELF_IPS
    _CACHED_HOST_SELF_IPS = None


def _parse_valid_ip(raw: str) -> str | None:
    candidate = str(raw or "").strip().strip("[]")
    if not candidate:
        return None
    if "%" in candidate:
        candidate = candidate.split("%", 1)[0]
    try:
        return str(ipaddress.ip_address(candidate))
    except ValueError:
        return None


def discover_host_self_ips(*, include_cloud_metadata: bool = True) -> frozenset[str]:
    """Discover this server's own local interface and public NAT/EIP addresses.

    Combines:
    - ``CORTEX_SELF_IPS`` comma-separated environment override (always dynamic);
    - Host network interface addresses via ``ip -j addr``;
    - Cloud instance metadata ``eipv4`` / ``public-ipv4`` on ``100.100.100.200``
      (unless ``CORTEX_DISABLE_CLOUD_SELF_IP_PROBE=1`` or ``include_cloud_metadata=False``).
    """
    global _CACHED_HOST_SELF_IPS
    found: set[str] = set()
    if include_cloud_metadata and _CACHED_HOST_SELF_IPS is not None:
        found.update(_CACHED_HOST_SELF_IPS)
    else:
        try:
            proc = subprocess.run(
                ["ip", "-j", "addr"],
                capture_output=True,
                text=True,
                timeout=1.0,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                for iface in json.loads(proc.stdout):
                    for info in iface.get("addr_info") or ():
                        parsed = _parse_valid_ip(info.get("local") or "")
                        if parsed:
                            found.add(parsed)
        except (OSError, subprocess.SubprocessError, ValueError):
            pass

        probe_disabled = os.environ.get("CORTEX_DISABLE_CLOUD_SELF_IP_PROBE", "").strip() in {
            "1",
            "true",
            "yes",
        }
        if include_cloud_metadata and not probe_disabled:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            for field in ("eipv4", "public-ipv4"):
                try:
                    req = urllib.request.Request(
                        f"http://100.100.100.200/latest/meta-data/{field}",
                        method="GET",
                    )
                    with opener.open(req, timeout=0.25) as resp:
                        parsed = _parse_valid_ip(resp.read(128).decode("utf-8", errors="ignore"))
                        if parsed:
                            found.add(parsed)
                except OSError:
                    break
            _CACHED_HOST_SELF_IPS = frozenset(found)

    raw_env = os.environ.get("CORTEX_SELF_IPS", "")
    for item in raw_env.split(","):
        parsed = _parse_valid_ip(item)
        if parsed:
            found.add(parsed)
    return frozenset(found)


def _normalize_self_ips(self_ips: Iterable[str] | None) -> frozenset[str]:
    if self_ips is None:
        return discover_host_self_ips()
    normalized: set[str] = set()
    for item in self_ips:
        parsed = _parse_valid_ip(item)
        if parsed:
            normalized.add(parsed)
    return frozenset(normalized)


def _is_gfw_teredo_bogon(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Detect synthetic ``2001::1`` Teredo AAAA poison injected on CN DNS."""
    if not isinstance(ip, ipaddress.IPv6Address):
        return False
    teredo = getattr(ip, "teredo", None)
    return teredo == _TEREDO_GFW_BOGON


def is_public_external_ip(
    raw_ip: str | ipaddress.IPv4Address | ipaddress.IPv6Address,
    *,
    self_ips: Iterable[str] | None = None,
) -> bool:
    """Return True iff ``raw_ip`` is a globally routable IP outside this server."""
    eff_self = _normalize_self_ips(self_ips)
    try:
        ip = (
            ipaddress.ip_address(raw_ip.split("%", 1)[0].strip("[]"))
            if isinstance(raw_ip, str)
            else raw_ip
        )
    except ValueError:
        return False

    def _valid_single(addr: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
        if str(addr) in eff_self:
            return False
        if (
            not addr.is_global
            or addr.is_private
            or addr.is_loopback
            or addr.is_link_local
            or addr.is_multicast
            or addr.is_reserved
            or addr.is_unspecified
        ):
            return False
        if isinstance(addr, ipaddress.IPv4Address) and (
            addr in _CGNAT_NET or addr in _BENCHMARK_NET
        ):
            return False
        return True

    if not _valid_single(ip):
        return False
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None and not _valid_single(ip.ipv4_mapped):
            return False
        if ip.sixtofour is not None and not _valid_single(ip.sixtofour):
            return False
        teredo = getattr(ip, "teredo", None)
        if teredo is not None and not all(_valid_single(part) for part in teredo):
            return False
    return True


def resolve_public_target_ips(
    host: str,
    port: int = 443,
    *,
    self_ips: Iterable[str] | None = None,
    resolver: Callable[..., list[tuple[Any, ...]]] | None = None,
) -> list[str]:
    """Validate ``host`` and return exclusively external public IPs (or ``[]``).

    Rejects ``localhost`` / local domains, non-global or self IP literals, and
    any hostname whose DNS answers include a local/private/loopback/CGNAT/self
    address (defeating split-record DNS rebinding). Synthetic ``2001::1`` Teredo
    AAAA bogons returned alongside valid global IPv4 records on CN resolvers are
    filtered out without ever being returned as connectable targets.
    """
    clean_host = (host or "").strip().strip("[]").lower().rstrip(".")
    if not clean_host or clean_host in {"localhost", "ip6-localhost", "ip6-loopback"}:
        return []
    if clean_host.endswith((".localhost", ".local", ".internal", ".home.arpa")):
        return []
    if "%" in clean_host:
        return []

    eff_self = _normalize_self_ips(self_ips)
    try:
        literal = ipaddress.ip_address(clean_host)
    except ValueError:
        literal = None
    if literal is not None:
        return [str(literal)] if is_public_external_ip(literal, self_ips=eff_self) else []

    lookup = resolver or socket.getaddrinfo
    try:
        infos = lookup(clean_host, int(port), type=socket.SOCK_STREAM)
    except (OSError, ValueError):
        return []
    if not infos:
        return []

    resolved_ips: list[ipaddress.IPv4Address | ipaddress.IPv6Address] = []
    seen: set[str] = set()
    for entry in infos:
        sockaddr = entry[4] if len(entry) >= 5 else ()
        raw_addr = str(sockaddr[0] if sockaddr else "").strip()
        if not raw_addr:
            continue
        if "%" in raw_addr:
            return []
        try:
            addr_obj = ipaddress.ip_address(raw_addr)
        except ValueError:
            return []
        key = str(addr_obj)
        if key not in seen:
            seen.add(key)
            resolved_ips.append(addr_obj)

    if not resolved_ips:
        return []

    public_ips: list[str] = []
    for addr_obj in resolved_ips:
        if is_public_external_ip(addr_obj, self_ips=eff_self):
            public_ips.append(str(addr_obj))
        elif _is_gfw_teredo_bogon(addr_obj):
            # Ignore synthetic 2001::1 AAAA poison only if another record is valid;
            # never include the bogon itself in connectable public_ips.
            continue
        else:
            # Any real loopback / RFC1918 / link-local / CGNAT / ULA / self IP
            # in the DNS answer set fails closed immediately.
            return []

    return public_ips


def _is_public_web_url(
    url_val: str,
    *,
    self_ips: Iterable[str] | None = None,
    resolver: Callable[..., list[tuple[Any, ...]]] | None = None,
) -> bool:
    """Return True when ``url_val`` is an http(s) URL targeting an external public host."""
    parsed = urlparse(url_val)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        return False
    if parsed.username is not None or parsed.password is not None:
        return False
    try:
        port = parsed.port or (443 if scheme == "https" else 80)
    except ValueError:
        return False
    host = parsed.hostname or ""
    return bool(
        resolve_public_target_ips(host, port, self_ips=self_ips, resolver=resolver)
    )

def _unwrap_json_scalar(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    stripped = value.strip()
    if not stripped or stripped[0] not in {'"', "{", "["}:
        return value
    try:
        return json.loads(stripped)
    except json.JSONDecodeError:
        return value


def _normalize_parameters(raw: Any) -> dict[str, Any]:
    unwrapped = _unwrap_json_scalar(raw)
    if not isinstance(unwrapped, dict):
        return {"value": unwrapped} if unwrapped is not None else {}
    return {str(key): _unwrap_json_scalar(val) for key, val in unwrapped.items()}


def workspace_file_permission(
    params: dict[str, Any], *, cwd: Path, additional_directories: list[str] | None = None,
    readonly_overlays: list[str] | None = None,
) -> bool:
    """Approve one native file operation within the configured child roots.

    Native terminal sandboxing remains independent. In particular, an execute
    permission is not a file operation and may be an unsandboxed retry.
    """
    tool = params.get("toolCall")
    if not isinstance(tool, dict) or tool.get("kind") not in {"read", "edit", "delete", "move"}:
        return False
    locations = tool.get("locations")
    if not isinstance(locations, list) or not locations:
        return False
    paths = []
    for location in locations:
        if not isinstance(location, dict) or not isinstance(location.get("path"), str) or not location["path"]:
            return False
        paths.append(location["path"])
    # AGY's actual edit_file input has Path, independent of the display title.
    raw = tool.get("rawInput")
    if isinstance(raw, dict) and "Path" in raw:
        if not isinstance(raw["Path"], str) or not raw["Path"]:
            return False
        paths.append(raw["Path"])
    roots = [cwd.resolve(), *(Path(p).resolve() for p in additional_directories or [])]
    try:
        overlays = [Path(p).resolve() for p in readonly_overlays or ()]
        requested = [Path(p) if Path(p).is_absolute() else cwd / p for p in paths]
        return all(any(p.resolve().is_relative_to(root) for root in roots)
                   and not any(p.resolve().is_relative_to(overlay)
                               or overlay.is_relative_to(p.resolve()) for overlay in overlays)
                   for p in requested)
    except (OSError, RuntimeError, ValueError):
        return False


def scoped_agy_permission(
    params: dict[str, Any],
    *,
    cwd: Path,
    additional_directories: list[str] | None = None,
    readable_directories: list[str] | None = None,
    readonly_overlays: list[str] | None = None,
    allowed_mcp_servers: list[str] | tuple[str, ...] | set[str] = (),
    allowed_url_hosts: list[str] | tuple[str, ...] | set[str] = (),
    allow_public_urls: bool = False,
    task_http: dict | None = None,
    allow_sandboxed_commands: bool = False,
    self_ips: Iterable[str] | None = None,
    url_resolver: Callable[..., list[tuple[Any, ...]]] | None = None,
) -> bool:
    """Approve one sandboxed AGY ACP request within explicit file, MCP, or URL bounds.

    When ``allow_sandboxed_commands`` is enabled (private workspace-write),
    commands keeping ``BypassSandbox`` disabled remain confined by AGY's native
    ``--sandbox`` and are approved when static monitors prompt (e.g. absolute
    paths). ``BypassSandbox`` escalations still only authorize the bound fixed
    task HTTP client, never an arbitrary host shell.
    """
    if not isinstance(params, dict):
        return False
    tool = params.get("toolCall")
    if not isinstance(tool, dict):
        return False
    kind = str(tool.get("kind") or "").strip().lower()
    if kind in {"edit", "delete", "move"}:
        return workspace_file_permission(
            params, cwd=cwd, additional_directories=additional_directories, readonly_overlays=readonly_overlays
        )
    if kind == "read" and isinstance(tool.get("locations"), list) and tool["locations"]:
        read_dirs = [*(additional_directories or []), *(readable_directories or [])]
        return workspace_file_permission(
            params, cwd=cwd, additional_directories=read_dirs
        )

    raw_name = str(
        tool.get("name") or tool.get("tool") or tool.get("title") or ""
    ).strip()
    raw_input = _normalize_parameters(
        tool.get("rawInput")
        if tool.get("rawInput") is not None
        else (tool.get("arguments") if tool.get("arguments") is not None else tool.get("args"))
    )
    allowed_servers = {
        str(s).strip() for s in (allowed_mcp_servers or ()) if str(s).strip() and str(s).strip() != "*"
    }
    if allowed_servers and (kind not in {'execute', 'command', 'terminal', 'bash'}
                            or raw_name.lower() == 'call_mcp_tool'
                            or raw_name.lower().startswith(('mcp_', 'mcp('))):
        mcp_server = ""
        if tool.get("server") or tool.get("mcpServer"):
            mcp_server = str(tool.get("server") or tool.get("mcpServer") or "")
        elif raw_name.lower() == "call_mcp_tool" or "ServerName" in raw_input or "server" in raw_input:
            mcp_server = str(raw_input.get("ServerName") or raw_input.get("server") or "")
        elif raw_name.startswith("mcp(") and raw_name.endswith(")"):
            mcp_server = raw_name[4:-1].partition("/")[0]
        elif raw_name.lower().startswith("mcp_"):
            rest = raw_name[4:]
            if "__" in rest:
                mcp_server = rest.split("__", 1)[0]
            else:
                for cand in sorted(allowed_servers, key=len, reverse=True):
                    norm_cand = cand.replace("-", "_")
                    if rest == cand or rest.startswith(cand + "_") or rest == norm_cand or rest.startswith(norm_cand + "_"):
                        mcp_server = cand
                        break
        elif "/" in raw_name and not raw_name.startswith("/"):
            cand = raw_name.split("/", 1)[0]
            if cand in allowed_servers:
                mcp_server = cand
        mcp_server = str(_unwrap_json_scalar(mcp_server) or "").strip().strip('"').strip("'")
        if mcp_server:
            return mcp_server in allowed_servers

    # AGY marks call_mcp_tool as execute too. Resolve its explicit server
    # grant above before applying shell-command policy to remaining requests.
    if kind in {"execute", "command", "terminal", "bash"}:
        raw=tool.get('rawInput') or tool.get('args') or {}
        command=raw.get('CommandLine') if isinstance(raw,dict) else None
        if (allow_sandboxed_commands and isinstance(raw,dict)
                and raw.get('BypassSandbox') in (None, False)
                and isinstance(command,str) and bool(command.strip())):
            return True
        if not task_http or not isinstance(command,str):return False
        try:argv=shlex.split(command)
        except ValueError:return False
        prefix=[task_http['client'],'--api-url',task_http['api_url'],'--token',task_http['token'],'--workspace',task_http.get('workspace',str(cwd))]
        return (shlex.join(argv)==command.strip() and argv[:len(prefix)]==prefix
                and len(argv)>=len(prefix)+2)

    allowed_hosts = {str(h).strip().lower() for h in (allowed_url_hosts or ()) if str(h).strip() and str(h).strip() != "*"}
    if (allowed_hosts or allow_public_urls) and raw_name.lower() in {"read_url", "read_url_content"}:
        url_val = str(
            _unwrap_json_scalar(raw_input.get("Url") or raw_input.get("url") or "")
        ).strip().strip('"').strip("'")
        if url_val:
            parsed = urlparse(url_val) if "://" in url_val else urlparse("http://" + url_val)
            scheme = parsed.scheme.lower()
            if scheme in {"http", "https"} and parsed.username is None and parsed.password is None:
                host = (parsed.hostname or "").strip().lower().rstrip(".")
                try:
                    eff_port = parsed.port or (443 if scheme == "https" else 80)
                except ValueError:
                    eff_port = None
                if host and eff_port is not None:
                    if host in allowed_hosts or f"{host}:{eff_port}" in allowed_hosts:
                        return True
                    if allow_public_urls and _is_public_web_url(
                        url_val if "://" in url_val else "http://" + url_val,
                        self_ips=self_ips,
                        resolver=url_resolver,
                    ):
                        return True

    return False

