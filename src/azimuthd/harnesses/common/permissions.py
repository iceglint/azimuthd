from azimuthd.tools.process.environment import env_value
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

from azimuthd.tools.process.network_scope import discover_host_self_ips, is_public_external_ip, reset_host_self_ips_cache, resolve_public_target_ips, _is_gfw_teredo_bogon, _normalize_self_ips, _parse_valid_ip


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
