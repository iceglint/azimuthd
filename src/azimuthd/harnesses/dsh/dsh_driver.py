"""Self-contained ACP (NDJSON JSON-RPC 2.0) stdio driver for native DSH."""
from azimuthd.core.edge.ports.paths import setting as deployment_setting
from azimuthd.core.edge.ports import paths
from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.tools.process.environment import mirror_env
import asyncio
from importlib.resources import files
import json
import os
from pathlib import Path
from urllib.parse import unquote, urlsplit
import re
import shutil
import signal
import tempfile

from azimuthd.harnesses.common.common import classify_failure_code, load_env_value
from azimuthd.harnesses.dsh.dsh_provider import DEFAULT_DSH_MODEL, DEFAULT_DSH_PROVIDER, DEFAULT_DEEPSEEK_API_KEY_FILE, provider as provider_spec
from azimuthd.harnesses.common.custom_provider import base_url, ensure_direct_no_proxy, upstream_model_id

DEFAULT_DSH_EXECUTABLE = paths.resolve_dsh_executable()
DEFAULT_DSH_HOME = str(paths.resolve_dsh_home())
DEFAULT_DSH_API_KEY_FILE = str(DEFAULT_DEEPSEEK_API_KEY_FILE)
DEFAULT_DSH_CONTEXT_WINDOW = 262144
DEFAULT_DSH_MAX_TOKENS = 32768
MODEL_TOKEN = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$')

# Capture alongside the driver: existing workers must not read a newer checkout.
_PROMPT_SOURCE = files(__package__).joinpath('dsh_prompt.mjs').read_bytes()
_FENCE_SOURCE = files(__package__).joinpath('dsh_fence.mjs').read_text(encoding='utf-8')
_FS_WORKER_SOURCE = files(__package__).joinpath('dsh_fs_worker.mjs').read_text(encoding='utf-8')
_SANDBOX_WRAP_SOURCE = files(__package__).joinpath('dsh_sandbox_wrap.sh').read_bytes()
_WEB_AUTHORITY_SOURCE = files(__package__).joinpath('dsh_web_authority.mjs').read_bytes()

# ACP validates these before mounting; reject an unusable declaration here so a
# session never starts with a silently missing tool surface.
MCP_SERVER_NAME = re.compile(r'^[A-Za-z0-9_-]{1,32}$')
_MCP_PRELOAD_FAILURE = re.compile(
    r'mcp-client\(([A-Za-z0-9_-]{1,32})\): initial connection or tool synchronization failed')


def _mcp_server_specs(servers):
    """Normalize ACP stdio MCP declarations into the wire shape dsh-acp accepts."""
    result = []
    names = set()
    for entry in servers or ():
        if not isinstance(entry, dict):
            raise ValueError('invalid DSH MCP server declaration')
        name = str(entry.get('name') or '')
        if MCP_SERVER_NAME.fullmatch(name) is None:
            raise ValueError('invalid DSH MCP server name')
        if name in names:
            raise ValueError(f'duplicate DSH MCP server name: {name}')
        names.add(name)
        command = str(entry.get('command') or '')
        if not command.startswith('/'):
            raise ValueError(f'DSH MCP server {name} requires an absolute command')
        args = [str(value) for value in (entry.get('args') or ())]
        env = []
        for key, value in (entry.get('env') or {}).items():
            text = '' if value is None else str(value)
            if not key or '=' in str(key) or '\0' in str(key) or '\0' in text:
                raise ValueError(f'DSH MCP server {name} has an invalid environment entry')
            env.append({'name': str(key), 'value': text})
        result.append({'name': name, 'command': command, 'args': args, 'env': env})
    return result


def _node_package_module(executable, package, relative='lib/index.js'):
    """Resolve one installed dsh dependency module next to the executable."""
    exe = Path(shutil.which(str(executable)) or str(executable))
    try:
        resolved = exe.resolve()
    except OSError:
        resolved = exe
    candidates = [resolved.parent.parent] if resolved.name == 'dsh' and resolved.parent.name == 'bin' else []
    if deployment_setting('CORTEX_DSH_PACKAGE_ROOT'):
        candidates.append(Path(deployment_setting('CORTEX_DSH_PACKAGE_ROOT')))
    for root in candidates:
        candidate = root / 'node_modules' / package / relative
        if candidate.is_file():
            return candidate.as_uri()
    return None


# dsh-acp reports a native session it cannot reopen as a JSON-RPC -32602
# invalid-params reply. Only the "unknown/unreadable session" messages mean the
# id itself is dead; the other -32602 replies (cwd mismatch, session already
# active, invalid MCP declaration) keep the same id recoverable once their
# cause is fixed and must not silently replace the conversation.
_RESUME_UNAVAILABLE = (
    'session is not resumable',
    'session not found',
    'no such session',
    'unknown session',
)


class DshError(RuntimeError):
    def __init__(self, code, detail=None, status=None, stop_reason=None, stderr_tail=None,
                 missing_model_route=None):
        self.code = code
        self.detail = detail
        self.status = status
        self.stop_reason = stop_reason
        self.stderr_tail = stderr_tail
        self.missing_model_route = missing_model_route
        super().__init__('dsh: ' + code + (f' ({detail})' if detail else ''))


def failure_code(value):
    """Classify native DSH / ACP diagnostics without leaking credentials."""
    return classify_failure_code(value)


def load_api_key(path, name='DEEPSEEK_API_KEY'):
    """Read one provider key from a guarded env file without logging it."""
    return load_env_value(path, name)


def _extract_text(content):
    if isinstance(content, dict):
        text = content.get('text')
        return text if isinstance(text, str) and text else ''
    if isinstance(content, list):
        parts = [_extract_text(item.get('content') if isinstance(item, dict) else None)
                 for item in content]
        return '\n'.join(p for p in parts if p)
    return ''


def _turn_status(stop_reason):
    norm = (stop_reason or '').strip().lower()
    if norm in {'cancelled', 'canceled'}:
        return 'cancelled'
    if norm in {'end_turn', 'endturn', 'completed', 'complete', 'stop'}:
        return 'completed'
    if norm in {'error', 'failed', 'max_turns'}:
        return 'failed'
    return 'unknown'


from azimuthd.harnesses.codex.app_server import _stream_lines


def resume_unavailable(exc) -> bool:
    """True when the native session id cannot be resumed and must be recreated."""
    if not isinstance(exc, DshError):
        return False
    detail = str(exc.detail or '').lower()
    return any(marker in detail for marker in _RESUME_UNAVAILABLE)


class DshDriver:
    def __init__(self, executable=DEFAULT_DSH_EXECUTABLE, cwd='.', *,
                 model=DEFAULT_DSH_MODEL, effort=None, conversation=None,
                 env=None, dsh_home=DEFAULT_DSH_HOME,
                 api_key_file=None,
                 provider=DEFAULT_DSH_PROVIDER, provider_config=None,
                 allow_host_defaults=True, explicit_base_url=None, unified_endpoint=None,
                 context_window=None,
                 max_tokens=None,
                 permission_mode='danger-full-access',
                 disallow_tools=False,
                 system_prompt='',
                 mcp_servers=None,
                 public_fence=None, workspace_grant=None, workspace_transport=None, strict_resume=False, public_web_search=True, private_project=None,
                 input_modalities=None, reasoning_efforts=None, managed_web=False, web_authorizer=None):
        model = model or DEFAULT_DSH_MODEL
        if not MODEL_TOKEN.fullmatch(model):
            raise ValueError('invalid DSH model identifier')
        if permission_mode not in ('workspace-write', 'danger-full-access', 'read-only'):
            raise ValueError('invalid DSH permission_mode')
        self.provider = provider_spec(provider, provider_config, allow_host_defaults=allow_host_defaults)
        if not allow_host_defaults and not (api_key_file and explicit_base_url):
            raise ValueError("scoped DSH requires an explicit credential file and endpoint")
        scoped_url = base_url(explicit_base_url) if not allow_host_defaults else None
        self.unified_endpoint = unified_endpoint
        self.provider_relay = None
        self.provider_api = self.provider.api or ('openai-completions' if scoped_url else None)
        capacity = ((self.provider.custom or {}).get('model_capacities') or {}).get(
            upstream_model_id(model, self.provider.name), {})
        context_window = context_window if context_window is not None else capacity.get('context_window', DEFAULT_DSH_CONTEXT_WINDOW)
        max_tokens = max_tokens if max_tokens is not None else capacity.get('max_tokens', DEFAULT_DSH_MAX_TOKENS)
        if not isinstance(context_window, int) or context_window <= 0:
            raise ValueError('invalid DSH context_window')
        if not isinstance(max_tokens, int) or max_tokens <= 0:
            raise ValueError('invalid DSH max_tokens')
        self.executable = str(executable)
        self.cwd = str(Path(cwd).resolve())
        self.model = model
        self.wire_model = upstream_model_id(model, self.provider.name)
        self.effort = effort
        self.applied_effort = None
        self.effort_status = 'unadvertised'
        self.input_modalities = tuple(input_modalities) if input_modalities is not None else None
        if self.input_modalities is not None and not set(self.input_modalities) <= {'text', 'image'}:
            raise ValueError('invalid DSH model input modalities')
        self.reasoning_efforts = dict(reasoning_efforts or {})
        self.managed_web = managed_web and public_web_search is True and not disallow_tools
        self.web_authorizer = web_authorizer
        self._web_server = None
        self.conversation = conversation
        self.strict_resume = strict_resume
        self.dsh_home = str(dsh_home)
        self.context_window = context_window
        self.max_tokens = max_tokens
        self.api_key_file = str(api_key_file) if api_key_file else str(self.provider.default_key_file or '')
        self.permission_mode = permission_mode
        self.disallow_tools = bool(disallow_tools)
        # Structured no-tool inference never mounts MCP or a public fence.
        self.mcp_servers = [] if self.disallow_tools else _mcp_server_specs(mcp_servers)
        from azimuthd.core.host.lifecycle.sandbox_layout import Layout
        self.workspace_grant = workspace_grant
        self.workspace_transport = workspace_transport
        self.public_fence = Layout.from_wire(public_fence) if public_fence and not self.disallow_tools else None
        if self.public_fence and self.permission_mode == 'read-only':
            self.public_fence = Layout.compile(
                allow_ro=[r.path for r in self.public_fence.rules if r.mode in ('rw', 'ro')],
                deny=[r.path for r in self.public_fence.rules if r.mode == 'deny'])
        self.public_web_search = public_web_search is True
        self.private_project = None
        if private_project and not (public_fence or disallow_tools) and permission_mode == 'workspace-write':
            project = Path(private_project)
            if not project.is_dir() or project.resolve() != project:
                raise ValueError('invalid native project directory')
            self.private_project = str(project)
        self.system_prompt = system_prompt or ''
        self.env = dict(os.environ if env is None and allow_host_defaults else (env or {}))
        if not allow_host_defaults:
            safe = {'PATH', 'LANG', 'LC_ALL', 'SSL_CERT_FILE', 'HOME', 'TMPDIR',
                    'XDG_CONFIG_HOME', 'XDG_DATA_HOME', 'CODEX_HOME'}
            self.env = {key: value for key, value in self.env.items() if key in safe}
        for key in list(self.env):
            if key.startswith(('STATION_', 'QQ_AGENT_')):
                del self.env[key]
        self.env['DSH_HOME'] = self.dsh_home
        self.env['DSH_PERMISSION_MODE'] = self.permission_mode
        mirror_env(self.env, 'AZIMUTH_DSH_STRUCTURED_NO_TOOLS', '1' if disallow_tools else '0')
        self.env['DSH_SYSTEM_PROMPT'] = self.system_prompt
        if not self.env.get(self.provider.api_key_env) and self.api_key_file:
            key = load_api_key(self.api_key_file, self.provider.api_key_env)
            if key:
                self.env[self.provider.api_key_env] = key
        url_env = self.provider.base_url_env
        url = scoped_url or ((self.env.get(url_env) if url_env else None) or self.provider.default_base_url or
               (load_api_key(self.api_key_file, url_env) if self.api_key_file and url_env else None) or '')
        self.base_url = base_url(url) if self.provider.custom is not None else url.rstrip('/')
        if not allow_host_defaults and not self.env.get(self.provider.api_key_env):
            raise DshError('local_credentials_missing', detail=f'Missing {self.provider.api_key_env} for scoped DSH')
        if (self.provider.custom or {}).get('direct_no_proxy'):
            ensure_direct_no_proxy(self.env, self.base_url)
        self.process = None
        self._runtime_dir = None
        self._reader_task = None
        self._stderr_task = None
        self.stderr_tail = b''
        self._pending = {}
        self._next_id = 0
        self._send_lock = asyncio.Lock()
        self._updates = asyncio.Queue()
        self._busy = False
        self._protocol_failure = None
        self.agent_info = {}
        self.init = {}
        # Set when a stale native id was replaced by a fresh ACP session, so
        # the harness can report and rebind the recovered identity.
        self.resume_recovered = None

    def _write_patch_file(self):
        self._runtime_dir = Path(tempfile.mkdtemp(prefix='dsh-acp-'))
        os.chmod(self._runtime_dir, 0o700)
        patch_path = self._runtime_dir / 'runtime.patch.yml'
        prompt_plugin = self._runtime_dir / 'prompt.mjs'
        prompt_plugin.write_bytes(_PROMPT_SOURCE)
        lines = []
        if self.provider_api:
            lines.extend([
                '- id: llm-pi-ai\n',
                '  config:\n',
                '    providers:\n',
                f'      {self.provider.name}:\n',
                f'        displayName: {json.dumps(self.provider.display_name, ensure_ascii=False)}\n',
                f'        apiKeyEnv: {json.dumps(self.provider.api_key_env)}\n',
                f'        api: {json.dumps(self.provider_api)}\n',
                f'        baseURL: {json.dumps(self.base_url)}\n',
                '        models:\n',
                f'          - id: {json.dumps(self.wire_model)}\n',
                f'            contextWindow: {self.context_window}\n',
                f'            maxTokens: {self.max_tokens}\n',
                '            reasoningEfforts: ' + (json.dumps(self.reasoning_efforts) if self.reasoning_efforts else 'false') + '\n',
            ])
            if self.input_modalities is not None:
                lines.append('            input: ' + json.dumps(self.input_modalities) + '\n')
        lines.extend([
            '- id: acp\n',
            '  config:\n',
            f'    provider: {json.dumps(self.provider.name)}\n',
            f'    model: {json.dumps(self.wire_model)}\n',
            '- id: system-prompt\n',
            '  config:\n',
        ])
        if self.disallow_tools:
            lines.append('    personaPrefix: "You are a structured data processor."\n')
        lines.extend([
            "    personaSuffix: '{{cortex_system_instructions}}'\n",
            '- insert:\n',
            '    - id: cortex-system-instructions\n',
            f'      name: {json.dumps(str(prompt_plugin))}\n',
        ])
        if self.public_fence:
            lines.extend(self._fence_patch_lines())
        elif self.managed_web and (not self.workspace_grant or self.workspace_grant.managed_origin):
            lines.extend(['- id: tool-web\n', '  config:\n', '    fetch: false\n',
                          '    search: true\n', '    searchTimeoutMs: 60000\n'])
        elif not self.public_web_search:
            lines.extend(['- id: tool-web\n', '  config:\n', '    search: false\n'])
        if self.managed_web:
            hook = self._runtime_dir / 'web-authority.mjs'
            hook.write_bytes(_WEB_AUTHORITY_SOURCE)
            lines.extend(['- insert:\n', '    - id: cortex-web-authority\n',
                          '      name: ' + json.dumps(str(hook)) + '\n', '      config:\n',
                          '        socketPath: ' + json.dumps(str(self._runtime_dir / 'web.sock')) + '\n'])
        if self.private_project:
            # ACP rejects additionalDirectories; use the operator's native
            # policy service, which feeds both fs-sandbox and shell profiles.
            lines.extend([
                '- id: sandbox-policy\n',
                '  config:\n',
                f'    mode: {json.dumps(self.permission_mode)}\n',
                f'    workspaceRoot: {json.dumps(self.cwd)}\n',
                f'    additionalWritableRoots: {json.dumps([self.private_project])}\n',
            ])
        patch_path.write_text(''.join(lines))
        os.chmod(patch_path, 0o600)
        return patch_path

    def _fence_patch_lines(self):
        """Materialize the public fence: fs read guard, shell masks, no host network."""
        fs_module = _node_package_module(self.executable, '@deepseek-ai/dsh-fs')
        local = _node_package_module(self.executable, '@deepseek-ai/dsh-fs-local')
        cordis = _node_package_module(self.executable, '@deepseek-ai/cordis')
        if not (fs_module and local and cordis):
            # Fail closed: an unfenced public session must never start.
            raise DshError('sandbox_unavailable', detail='dsh-fs module not found next to the DSH executable')
        fence_file = self._runtime_dir / 'fence.json'
        fence_file.write_text(json.dumps(self.public_fence.wire(), ensure_ascii=False))
        os.chmod(fence_file, 0o600)
        fence_plugin = self._runtime_dir / 'fence.mjs'
        fence_plugin.write_text(_FENCE_SOURCE.replace('__CORTEX_FS_MODULE__', fs_module))
        os.chmod(fence_plugin, 0o600)
        from azimuthd.harnesses.common.isolation import materialize
        worker = self._runtime_dir / 'fs-worker.mjs'
        worker.write_text(_FS_WORKER_SOURCE.replace('__CORTEX_FS_LOCAL__', local)
                          .replace('__CORTEX_CORDIS__', cordis))
        package_root = Path(unquote(urlsplit(fs_module).path)).parents[4]
        executable_root = Path(shutil.which(self.executable) or self.executable).resolve().parents[1]
        dependencies = [package_root / 'node_modules']
        if (executable_root / 'node').is_dir():
            dependencies.append(executable_root / 'node')
        materialize(self.public_fence, self._runtime_dir, self.cwd, worker=worker, dependencies=dependencies,
                    grant=self.workspace_grant, transport=self.workspace_transport)
        wrapper = self._runtime_dir / 'bwrap-wrap.sh'
        wrapper.write_bytes(_SANDBOX_WRAP_SOURCE)
        os.chmod(wrapper, 0o700)
        lines = [
            # The bound workspace is the project root, even without .git.
            # Upstream's default parent probes fail on the sealed directories.
            '- id: agent-instructions\n',
            '  config:\n',
            '    projectRootMarkers: []\n',
            # DSH replaces the row config; retain dsh-base's required budget.
            '    maxBytes: 65536\n',
            '- insert:\n',
            '    - id: cortex-public-fence\n',
            f'      name: {json.dumps(str(fence_plugin))}\n',
            '      config:\n',
            f'        maskFile: {json.dumps(str(fence_file))}\n',
            f'        workspace: {json.dumps(self.cwd)}\n',
            f'        runner: {json.dumps(str(wrapper))}\n',
            f'        worker: {json.dumps(str(worker))}\n',
            f'        mode: {json.dumps(self.permission_mode)}\n',
            # The host-side fetcher reaches intranet/loopback; public groups
            # keep web_search and the public egress MCP path instead.
            '- id: tool-web\n',
            '  config:\n',
            '    fetch: false\n',
            f'    search: {str(self.public_web_search).lower()}\n',
            '    searchTimeoutMs: 60000\n',
            # glob/grep spawn ripgrep through ctx.subprocess, which is NOT the
            # sandboxed shell: it would read any host path the model names.
            '- id: tool-fs-search\n',
            '  disabled: true\n',
        ]
        lines.extend([
            '- id: sandbox\n',
            '  config:\n',
            '    runnerCommand: [' + json.dumps(str(wrapper)) + ']\n',
            '    runnerFailureSignatures: ["bwrap: "]\n',
        ])
        return lines

    async def _send(self, message):
        proc = self.process
        if proc is None or proc.stdin is None or proc.returncode is not None:
            tail = self.stderr_tail.decode(errors='replace')[-500:] if self.stderr_tail else None
            code = failure_code(tail) if tail else 'process_exited'
            raise DshError(code if code != 'turn_failed' else 'process_exited',
                           detail=tail, stderr_tail=tail)
        raw = (json.dumps(message, ensure_ascii=False, separators=(',', ':')) + '\n').encode()
        async with self._send_lock:
            proc.stdin.write(raw)
            await proc.stdin.drain()

    async def _request(self, method, params=None, *, timeout=60):
        loop = asyncio.get_running_loop()
        self._next_id += 1
        req_id = self._next_id
        fut = loop.create_future()
        self._pending[req_id] = fut
        await self._send({'jsonrpc': '2.0', 'id': req_id, 'method': method, 'params': dict(params or {})})
        try:
            response = await asyncio.wait_for(fut, timeout=timeout)
        except BaseException:
            self._pending.pop(req_id, None)
            raise
        if 'error' in response:
            err = response['error']
            detail = json.dumps(err, ensure_ascii=False)[:400] if isinstance(err, (dict, list)) else str(err)[:400]
            data = err.get('data') if isinstance(err, dict) else None
            native_detail = data.get('details') if isinstance(data, dict) else None
            if method in {'session/new', 'session/resume'} and isinstance(native_detail, str):
                preload = _MCP_PRELOAD_FAILURE.fullmatch(native_detail)
                if preload and any(spec['name'] == preload[1] for spec in self.mcp_servers):
                    raise DshError('mcp_preload_failed',
                                   detail=f'DSH MCP server {preload[1]} failed to connect or list tools before prompt submission')
            missing = re.fullmatch(r'pi-ai provider "([^"]+)" has no configured model "([^"]+)"',
                                   native_detail or '') if isinstance(native_detail, str) else None
            code = 'model_unavailable' if missing else failure_code(detail)
            raise DshError(code, detail=detail,
                           missing_model_route=missing.groups() if missing else None,
                           stderr_tail=self.stderr_tail.decode(errors='replace')[-1000:] if self.stderr_tail else None)
        result = response.get('result')
        if not isinstance(result, dict):
            raise DshError('protocol_error', detail=f'{method} result is not an object')
        return result

    async def _answer_server_request(self, message):
        method = str(message.get('method') or '')
        req_id = message.get('id')
        try:
            if method == 'session/request_permission':
                allow = (self.permission_mode == 'danger-full-access' and not self.disallow_tools)
                if self.disallow_tools:
                    self._protocol_failure = DshError('unexpected_tool_call',
                                                      detail='permission requested while tools disallowed')
                params = message.get('params') or {}
                options = params.get('options') or ()
                tool = params.get('toolCall') or {}
                approve = getattr(self, 'approval_request', None)
                if (approve and not allow and not self.disallow_tools and not self.public_fence
                        and self.permission_mode == 'workspace-write' and tool):
                    allow = await approve(str(req_id), 'dsh.tool',
                                          {k: v for k, v in tool.items() if k != 'toolCallId'})
                kind = 'allow_once' if allow else 'reject_once'
                option_id = next((option['optionId'] for option in options
                                  if option.get('kind') == kind and option.get('optionId')),
                                 'allow-once' if allow else 'reject-once')
                await self._send({'jsonrpc': '2.0', 'id': req_id,
                                  'result': {'outcome': {'outcome': 'selected', 'optionId': option_id}}})
                return
            await self._send({'jsonrpc': '2.0', 'id': req_id,
                              'error': {'code': -32601, 'message': f'client does not support {method}'}})
        except Exception:
            pass

    def _fail_pending(self, exc):
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(exc)
                fut.exception()
        self._pending.clear()
        self._updates.put_nowait({'_eof': exc})

    async def _read_stdout(self):
        try:
            async for raw in _stream_lines(self.process.stdout):
                try:
                    msg = json.loads(raw.decode('utf-8', errors='replace'))
                except ValueError:
                    err = DshError('protocol_error', detail='invalid JSON from DSH ACP')
                    self._protocol_failure = err
                    self._fail_pending(err)
                    return
                if not isinstance(msg, dict):
                    err = DshError('protocol_error', detail='ACP record is not an object')
                    self._protocol_failure = err
                    self._fail_pending(err)
                    return
                if 'method' in msg and 'id' in msg:
                    asyncio.create_task(self._answer_server_request(msg))
                elif 'method' in msg:
                    await self._updates.put(msg)
                elif 'id' in msg:
                    try:
                        key = int(msg['id'])
                    except (TypeError, ValueError):
                        key = msg['id']
                    fut = self._pending.pop(key, None)
                    if fut is not None and not fut.done():
                        fut.set_result(msg)
                else:
                    err = DshError('protocol_error', detail='ACP record missing method and id')
                    self._protocol_failure = err
                    self._fail_pending(err)
                    return
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._fail_pending(exc)
            return
        tail = self.stderr_tail.decode(errors='replace')[-500:] if self.stderr_tail else None
        code = failure_code(tail) if tail else 'process_exited'
        self._fail_pending(DshError(code if code != 'turn_failed' else 'process_exited',
                                    detail=tail,
                                    stderr_tail=self.stderr_tail.decode(errors='replace')[-1000:] if self.stderr_tail else None))

    async def _read_stderr(self):
        async for raw in _stream_lines(self.process.stderr):
            self.stderr_tail = (self.stderr_tail + raw)[-16384:]

    async def _authorize_web(self, reader, writer):
        try:
            phase = (await asyncio.wait_for(reader.readline(), 2)).strip().decode('ascii')
            if phase not in {'discover', 'invoke'} or not self.web_authorizer:
                raise PermissionError('web capability unavailable')
            self.web_authorizer.require('web.search', phase=phase)
            writer.write(b'allow\n')
        except (PermissionError, OSError, UnicodeError, ValueError, TimeoutError):
            writer.write(b'deny\n')
        finally:
            try:
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

    async def start(self):
        if self.process is not None and self.process.returncode is None and self.conversation:
            return self.conversation
        if not self.unified_endpoint and not self.env.get(self.provider.api_key_env):
            raise DshError('local_credentials_missing',
                           detail=f'Missing {self.provider.api_key_env} for {self.provider.name}')
        try:
            if self.unified_endpoint:
                from azimuthd.harnesses.common.provider_runtime import ProviderRelay
                self.provider_relay = ProviderRelay(self.unified_endpoint)
                self.base_url = await self.provider_relay.start()
                self.env[self.provider.api_key_env] = self.provider_relay.token
                ensure_direct_no_proxy(self.unified_endpoint.network_environment(self.env), self.base_url)
            patch_path = self._write_patch_file()
            if self.managed_web:
                self._web_server = await asyncio.start_unix_server(
                    self._authorize_web, path=str(self._runtime_dir / 'web.sock'), limit=128)
            if self.public_fence:
                import subprocess
                from azimuthd.harnesses.common.isolation import probe
                try:
                    checks = await asyncio.to_thread(
                        probe, self._runtime_dir / 'bwrap-wrap.sh', self.cwd,
                        readonly='/usr/bin/true', outside=self._runtime_dir / 'fence.json',
                        writable=self.permission_mode != 'read-only',
                        network=self.workspace_grant.network.egress_mode if self.workspace_grant else 'netns_socket_proxy')
                except (OSError, ValueError, subprocess.SubprocessError) as exc:
                    raise DshError('sandbox_unavailable', detail='public namespace self-check could not run') from exc
                if set(checks) != {'read_write', 'read_only', 'cross_link', 'network'} or not all(checks.values()):
                    raise DshError('sandbox_unavailable', detail='public namespace self-check failed')
        except BaseException:
            await self.close()
            raise
        command = [self.executable, '--profile', 'acp', '--patch', str(patch_path)]
        try:
            self.process = await asyncio.create_subprocess_exec(
                *command, cwd=self.cwd, env=self.env,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE, start_new_session=True)
        except OSError as exc:
            await self.close()
            raise DshError('process_exited', detail=type(exc).__name__) from exc
        self._reader_task = asyncio.create_task(self._read_stdout())
        self._stderr_task = asyncio.create_task(self._read_stderr())
        try:
            init = await self._request('initialize', {
                'protocolVersion': 1,
                'clientCapabilities': {
                    'fs': {'readTextFile': False, 'writeTextFile': False},
                    'terminal': False,
                },
                'clientInfo': {'name': 'cortex', 'version': '1'},
            }, timeout=60)
            self.init = init
            self.agent_info = dict(init.get('agentInfo') or {})
            if not self.agent_info.get('name'):
                raise DshError('invalid_init', detail='missing ACP agentInfo.name')
            self.resume_recovered = None
            res = await self._open_conversation(timeout=60)
            native = res.get('sessionId') or self.conversation
            if not isinstance(native, str) or not native:
                raise DshError('invalid_init', detail='missing ACP sessionId')
            if self.conversation and native != self.conversation:
                raise DshError('resume_mismatch', detail=f'expected {self.conversation}, got {native}')
            self.conversation = native
            if bind := getattr(self, 'native_guard_bind', None):
                await bind(native)
            await self._negotiate_effort(res, native)
            return native
        except DshError:
            await self.close()
            raise
        except TimeoutError as exc:
            await self.close()
            raise DshError('turn_timeout', detail='ACP startup timeout') from exc
        except BaseException:
            await self.close()
            raise

    async def _open_conversation(self, *, timeout=60):
        """Resume the bound native session, or recreate it when the id is dead.

        A per-group DSH_HOME can move while the Core session keeps its old
        native id (group isolation switched the store, not the binding). The
        ACP server is the authority on whether that id is still readable, so a
        rejected resume becomes a fresh session instead of failing every later
        turn on the same id; the harness's `started` event rebinds the new one.
        """
        params = {'cwd': self.cwd, 'mcpServers': list(self.mcp_servers)}
        async def create():
            guard = getattr(self, 'native_creation_guard', None)
            if not guard:
                return await self._request('session/new', params, timeout=timeout)
            async with guard():
                result = await self._request('session/new', params, timeout=timeout)
                native = result.get('sessionId')
                if not isinstance(native, str) or not native:
                    raise DshError('invalid_init', detail='missing ACP sessionId')
                await self.native_guard_bind(native)
                return result

        if not self.conversation:
            return await create()
        requested = (self.provider.name, self.wire_model)
        try:
            resumed = await self._request('session/resume', {
                'sessionId': self.conversation, **params,
            }, timeout=timeout)
        except DshError as exc:
            stale_route = exc.missing_model_route and exc.missing_model_route != requested
            if self.strict_resume or not (resume_unavailable(exc) or stale_route):
                raise
            if getattr(self, 'recover_missing_native', False):
                raise CortexError('native_context_unavailable', 'The bound DSH conversation is unreadable.',
                                  category='context') from exc
            detail = ('saved model route differs from the current DSH selection'
                      if stale_route else str(exc.detail or '')[:400])
        else:
            # DSH ACP rc.5 advertises the persisted route as a model option.
            # A successful resume need not imply that the requested route loaded.
            actual = self._resumed_model_route(resumed)
            if not actual or actual == requested:
                return resumed
            detail = 'saved model route differs from the current DSH selection'
            if self.strict_resume:
                raise DshError('model_unavailable', detail=detail)
            if getattr(self, 'recover_missing_native', False):
                raise CortexError('native_context_unavailable', detail, category='context')
            await self._request('session/close', {'sessionId': self.conversation}, timeout=timeout)
        self.resume_recovered = {'native_session_id': self.conversation, 'detail': detail}
        self.conversation = None
        return await create()

    @staticmethod
    def _effort_option(result):
        return next((option for option in result.get('configOptions') or ()
                     if isinstance(option, dict) and (option.get('id') == 'reasoning_effort'
                                                      or option.get('category') == 'thought_level')), None)

    async def _negotiate_effort(self, result, native):
        option = self._effort_option(result)
        self.applied_effort = option.get('currentValue') if option else None
        self.effort_status = 'unadvertised' if not option else 'default'
        if self.effort is None:
            return
        if not option:
            raise DshError('unsupported_effort', detail='requested effort was not advertised by the native session')

        def choices(options):
            for option in options:
                if isinstance(option, dict):
                    if isinstance(option.get('value'), str):
                        yield option['value']
                    yield from choices(option.get('options') or ())

        if self.effort not in set(choices(option.get('options') or ())):
            self.effort_status = 'unsupported'
            raise DshError('unsupported_effort', detail='requested effort is absent from native session options')
        if self.applied_effort != self.effort:
            selected = await self._request('session/set_config_option', {
                'sessionId': native, 'configId': option['id'], 'value': self.effort})
            confirmed = self._effort_option(selected)
            self.applied_effort = confirmed.get('currentValue') if confirmed else None
        self.effort_status = 'applied' if self.applied_effort == self.effort else 'unconfirmed'
        if self.effort_status != 'applied':
            raise DshError('unsupported_effort', detail='native session did not confirm the requested effort')

    @staticmethod
    def _resumed_model_route(result):
        for option in result.get('configOptions') or ():
            if not isinstance(option, dict) or option.get('id') != 'model':
                continue
            try:
                route = json.loads(option['currentValue'])
            except (KeyError, TypeError, ValueError):
                return None
            if isinstance(route, list) and len(route) == 2 and all(isinstance(s, str) for s in route):
                return tuple(route)
        return None

    async def run(self, prompt, *, timeout, on_submitted=None, on_response=None):
        if self._busy:
            raise DshError('concurrent_turn')
        self._busy = True
        self._protocol_failure = None
        while not self._updates.empty():
            try:
                self._updates.get_nowait()
            except asyncio.QueueEmpty:
                break

        step_index = 0
        current_chunks = []
        published_segments = []
        num_turns = 1

        async def flush_segment():
            nonlocal step_index
            text = ''.join(current_chunks)
            current_chunks.clear()
            if not text.strip():
                return None
            step_index += 1
            published_segments.append((step_index, text))
            if on_response is not None:
                await on_response(step_index, text)
            return text

        async def drain_updates():
            nonlocal num_turns
            while not self._updates.empty():
                msg = self._updates.get_nowait()
                if '_eof' in msg:
                    continue
                if msg.get('method') != 'session/update':
                    continue
                params = msg.get('params') if isinstance(msg.get('params'), dict) else {}
                if params.get('sessionId') and params.get('sessionId') != self.conversation:
                    raise DshError('resume_mismatch', detail='session/update sessionId mismatch')
                update = params.get('update') if isinstance(params.get('update'), dict) else {}
                tag = update.get('sessionUpdate')
                if tag == 'agent_message_chunk':
                    delta = _extract_text(update.get('content'))
                    if delta:
                        current_chunks.append(delta)
                elif tag == 'tool_call':
                    if self.disallow_tools:
                        raise DshError('unexpected_tool_call', detail=str(update.get('title') or 'tool_call')[:120])
                    num_turns += 1
                    await flush_segment()

        started = asyncio.get_running_loop().time()
        try:
            await self.start()
            async with asyncio.timeout(timeout):
                prompt_task = asyncio.create_task(self._request(
                    'session/prompt',
                    {'sessionId': self.conversation, 'prompt': [{'type': 'text', 'text': prompt}]},
                    timeout=timeout,
                ))
                if on_submitted is not None:
                    on_submitted()
                try:
                    while not prompt_task.done():
                        if self._protocol_failure is not None:
                            raise self._protocol_failure
                        wait_update = asyncio.create_task(self._updates.get())
                        done, _ = await asyncio.wait(
                            {prompt_task, wait_update}, return_when=asyncio.FIRST_COMPLETED
                        )
                        if wait_update in done:
                            first = wait_update.result()
                            # Put back in order only via inline handling:
                            if '_eof' not in first and first.get('method') == 'session/update':
                                params = first.get('params') if isinstance(first.get('params'), dict) else {}
                                if params.get('sessionId') and params.get('sessionId') != self.conversation:
                                    raise DshError('resume_mismatch', detail='session/update sessionId mismatch')
                                update = params.get('update') if isinstance(params.get('update'), dict) else {}
                                tag = update.get('sessionUpdate')
                                if tag == 'agent_message_chunk':
                                    delta = _extract_text(update.get('content'))
                                    if delta:
                                        current_chunks.append(delta)
                                elif tag == 'tool_call':
                                    if self.disallow_tools:
                                        raise DshError('unexpected_tool_call',
                                                       detail=str(update.get('title') or 'tool_call')[:120])
                                    num_turns += 1
                                    await flush_segment()
                            await drain_updates()
                        else:
                            wait_update.cancel()
                            await asyncio.gather(wait_update, return_exceptions=True)
                    result = await prompt_task
                except BaseException:
                    if not prompt_task.done():
                        try:
                            if self.conversation and self.process and self.process.returncode is None:
                                await self._send({'jsonrpc': '2.0', 'method': 'session/cancel',
                                                  'params': {'sessionId': self.conversation}})
                        except Exception:
                            pass
                        prompt_task.cancel()
                        await asyncio.gather(prompt_task, return_exceptions=True)
                    raise
                await drain_updates()
                if self._protocol_failure is not None:
                    raise self._protocol_failure
                stop_reason = result.get('stopReason')
                status = _turn_status(stop_reason)
                tail = self.stderr_tail.decode(errors='replace')[-1000:] if self.stderr_tail else None
                if status == 'cancelled':
                    raise DshError('canceled', detail=str(stop_reason), status='CANCELLED',
                                   stop_reason=stop_reason, stderr_tail=tail)
                if status != 'completed':
                    code = failure_code(stop_reason or tail or status)
                    raise DshError(code, detail=str(stop_reason or status), status='FAILED',
                                   stop_reason=stop_reason, stderr_tail=tail)
                final_text = await flush_segment()
                if final_text is None:
                    if published_segments:
                        final_text = published_segments[-1][1]
                    else:
                        raise DshError('empty_response', status='SUCCESS', stop_reason=stop_reason)
                duration = round(asyncio.get_running_loop().time() - started, 3)
                return {
                    'conversation_id': self.conversation,
                    'status': 'SUCCESS',
                    'stop_reason': stop_reason,
                    'response': final_text,
                    'num_turns': num_turns,
                    'duration_seconds': duration,
                }
        except BaseException:
            await self.close()
            raise
        finally:
            self._busy = False

    async def close(self):
        if self._web_server is not None:
            self._web_server.close()
            await self._web_server.wait_closed()
            self._web_server = None
        proc = self.process
        self.process = None
        if proc is not None:
            if proc.stdin is not None:
                try:
                    proc.stdin.close()
                except Exception:
                    pass
            if proc.returncode is None:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(proc.wait(), timeout=3)
                except asyncio.TimeoutError:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    await asyncio.gather(proc.wait(), return_exceptions=True)
        for task in (self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(*(t for t in (self._reader_task, self._stderr_task) if t is not None),
                             return_exceptions=True)
        self._reader_task = None
        self._stderr_task = None
        if self.provider_relay:
            await self.provider_relay.close()
            self.provider_relay = None
        if self._runtime_dir is not None:
            shutil.rmtree(self._runtime_dir, ignore_errors=True)
            self._runtime_dir = None
