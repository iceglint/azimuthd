"""Public address checks used by network-policy adapters."""
import errno
import ipaddress
import json
import socket
import subprocess
import urllib.request
from typing import Any, Callable, Iterable

from azimuthd.tools.process.environment import env_value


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


def _interface_ips() -> set[str]:
    proc = subprocess.run(["ip", "-j", "addr"], capture_output=True, text=True,
                          timeout=1.0, check=True)
    return {str(ipaddress.ip_address(info["local"]))
            for iface in json.loads(proc.stdout) for info in iface.get("addr_info", ())}


def off_host(ips: list[str]) -> bool:
    """Check the whole pinned batch against current interfaces, including on retry."""
    try:
        try:
            local = _interface_ips()
        except FileNotFoundError:
            # No iproute2: ask the kernel about each address without listening
            # or sending traffic. Only a definite 'not local' permits the hop.
            for raw in ips:
                ip = ipaddress.ip_address(raw)
                family = socket.AF_INET if ip.version == 4 else socket.AF_INET6
                with socket.socket(family, socket.SOCK_STREAM) as probe:
                    try:
                        probe.bind((raw, 0))
                    except OSError as exc:
                        if exc.errno == errno.EADDRNOTAVAIL:
                            continue
                        raise
                    return False
            return True
        return bool(local) and _normalize_self_ips(local).isdisjoint(_normalize_self_ips(ips))
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
        return False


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
            found.update(_interface_ips())
        except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
            pass

        probe_disabled = env_value("AZIMUTH_DISABLE_CLOUD_SELF_IP_PROBE", "").strip() in {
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

    raw_env = env_value("AZIMUTH_SELF_IPS", "")
    for item in raw_env.split(","):
        parsed = _parse_valid_ip(item)
        if parsed:
            found.add(parsed)
    return frozenset(found)


def _normalize_self_ips(self_ips: Iterable[str] | None) -> frozenset[str]:
    if self_ips is None:
        self_ips = discover_host_self_ips()
    normalized: set[str] = set()
    for item in self_ips:
        parsed = _parse_valid_ip(item)
        if parsed:
            normalized.add(parsed)
            mapped = getattr(ipaddress.ip_address(parsed), "ipv4_mapped", None)
            if mapped:
                normalized.add(str(mapped))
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
        if str(addr) in eff_self or getattr(addr, "is_site_local", False):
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


def is_local_name(host: str) -> bool:
    return host in {"localhost", "ip6-localhost", "ip6-loopback", "home.arpa"} or host.endswith(
        (".localhost", ".local", ".internal", ".home.arpa")
    )


def proxy_domain(host: str) -> bool:
    """Only delegate DNS names; ambiguous IPv4 spellings need local validation."""
    if is_local_name(host) or not host.isascii():
        return False
    labels = host.split(".")
    if any(not label or not label.replace("-", "a").replace("_", "a").isalnum() for label in labels):
        return False
    return not all(
        label.isdecimal() or (label.startswith("0x") and all(c in "0123456789abcdef" for c in label[2:]))
        for label in labels
    )


def resolve_public_target_ips(
    host: str,
    port: int = 443,
    *,
    self_ips: Iterable[str] | None = None,
    resolver: Callable[..., list[tuple[Any, ...]]] | None = None,
    strict_batch: bool = False,
) -> list[str]:
    """Validate ``host`` and return exclusively external public IPs (or ``[]``).

    Rejects ``localhost`` / local domains, non-global or self IP literals, and
    any hostname whose DNS answers include a local/private/loopback/CGNAT/self
    address (defeating split-record DNS rebinding). Synthetic ``2001::1`` Teredo
    AAAA bogons returned alongside valid global IPv4 records on CN resolvers are
    filtered out for legacy URL permission checks. The gateway sets strict_batch
    to reject even those mixed records before attempting any connection.
    """
    clean_host = (host or "").strip().strip("[]").lower().rstrip(".")
    if not clean_host or is_local_name(clean_host) or "%" in clean_host:
        return []

    eff_self = _normalize_self_ips(self_ips)
    try:
        literal = ipaddress.ip_address(clean_host)
    except ValueError:
        literal = None
    if literal is not None:
        return [str(literal)] if is_public_external_ip(literal, self_ips=eff_self) else []

    resolved_ips = resolve_addresses(clean_host, port, resolver=resolver)
    public_ips: list[str] = []
    for addr_obj in resolved_ips:
        if is_public_external_ip(addr_obj, self_ips=eff_self):
            public_ips.append(str(addr_obj))
        elif strict_batch or not _is_gfw_teredo_bogon(addr_obj):
            # Reject mixed answers as a set. Never dial a synthetic bogon.
            return []
    return public_ips


def resolve_addresses(host, port, *, resolver=None):
    """Resolve once, returning only parsed IPs, including for scoped endpoints."""
    lookup = resolver or socket.getaddrinfo
    try:
        infos = lookup(host, int(port), type=socket.SOCK_STREAM)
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

    return resolved_ips
