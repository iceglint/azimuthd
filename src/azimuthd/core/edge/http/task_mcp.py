"""Task-bound native MCP transport; reuses Core leases, API and input files.

The agent receives typed tools, not a host shell or a second credentials store.
Persistent native sessions resolve the active turn's existing lease per call.
"""
import argparse
from contextlib import closing, ExitStack
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time
from typing import Literal
import urllib.parse


from azimuthd.core.edge.ports.task_wire import canonical_task_path
from azimuthd.core.edge.http.mcp_stdio import StdioMCP, CallToolResult, ImageContent, TextContent


def NoRedirect():
    """Build the no-redirect handler only when an HTTP tool is needed."""
    from urllib.request import HTTPRedirectHandler

    class Handler(HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None

    return Handler()


_HOST_CALL_TIMEOUT_SECONDS = 150


class _TaskMcpArgumentParser(argparse.ArgumentParser):
    """Bind separate option values so leading '-' tokens are never misread as flags."""

    _VALUE_FLAGS = frozenset({'--database', '--session', '--api-url', '--exposure', '--generation'})

    def parse_args(self, args=None, namespace=None):
        raw = sys.argv[1:] if args is None else list(args)
        normalized = []
        words = iter(raw)
        for word in words:
            if word in self._VALUE_FLAGS:
                value = next(words, None)
                word = word if value is None else f'{word}={value}'
            normalized.append(word)
        return super().parse_args(normalized, namespace)


class TaskTools:
    def __init__(self, database, session_id, api_url, exposure=None, *, generation=None):
        self.database = Path(database).resolve()
        self.session_id = session_id
        self.api_url = api_url.rstrip('/')
        self.exposure = exposure
        self.generation = generation
        self.expected_owner = None
        self.executions = None
        if exposure:
            from azimuthd.core.isolation.execution import WorkspaceExecutions
            self.executions = WorkspaceExecutions(self._execution_authorized)
        origin = urllib.parse.urlsplit(self.api_url)
        if origin.scheme not in {'http', 'https'} or not origin.hostname or origin.username or origin.password or origin.query or origin.fragment:
            raise ValueError('invalid task API origin')

    def lease(self):
        with closing(sqlite3.connect(self.database.as_uri() + '?mode=ro', uri=True)) as db:
            db.execute('PRAGMA query_only=ON')
            db.row_factory = sqlite3.Row
            now = time.time()
            row = db.execute('''SELECT l.*, t.target AS turn_target, s.data AS session_data
                FROM leases l JOIN turns t
                ON t.turn_id=l.task_id AND t.session_id=l.session_id
                JOIN sessions s ON s.session_id=l.session_id
                WHERE l.session_id=? AND l.active=1 AND l.expires>? AND t.state='running'
                AND json_extract(l.context,'$.execution_generation') IS ?
                ORDER BY l.rowid DESC LIMIT 1''', (self.session_id, now, self.generation)).fetchone()
            if row:
                if self.expected_owner and self.expected_owner != (row['task_id'], row['token']):
                    raise ValueError('No active task lease for this native session: lease_changed_during_lookup')
                if self.generation:
                    from azimuthd.core.edge.ports.control import process_birth
                    context = json.loads(row['context'])
                    owner = db.execute("SELECT pid,birth FROM workers WHERE session_id=? AND state IN ('running','idle')",
                                       (self.session_id,)).fetchone()
                    if (not owner or owner['pid'] != context.get('pid') or owner['birth'] != context.get('birth')
                            or process_birth(owner['pid']) != owner['birth']):
                        raise ValueError('No active task lease for this native session: worker_changed')
                return dict(row)
            # The fallback only diagnoses; it never resolves a credential.
            latest = db.execute('''SELECT l.active, l.expires, t.state
                FROM leases l LEFT JOIN turns t ON t.turn_id=l.task_id AND t.session_id=l.session_id
                JOIN sessions s ON s.session_id=l.session_id
                WHERE l.session_id=? ORDER BY l.rowid DESC LIMIT 1''', (self.session_id,)).fetchone()
            if latest is None:
                reason = 'no_lease_found'
            elif not latest['active']:
                reason = 'lease_inactive'
            elif latest['expires'] <= now:
                reason = f"lease_expired(expired_at={latest['expires']:.3f}, now={now:.3f})"
            elif latest['state'] != 'running':
                reason = f"task_not_running(state={latest['state'] or 'missing'})"
            else:
                # A new lease can appear between the two read statements.
                reason = 'lease_changed_during_lookup'
            raise ValueError(f'No active task lease for this native session: {reason}')

    @staticmethod
    def lease_session(lease):
        session = json.loads(lease['session_data'])
        target = session['target']
        turn = json.loads(lease['turn_target']) if lease['turn_target'] else target
        keys = ('platform', 'channel')
        if any(turn[key] != target[key] for key in keys):
            raise ValueError('Lease target does not match its session')
        return session

    def _open_task_response(self, lease, method, path, body=None):
        import urllib.request

        if not path.startswith('/') or path.startswith('//') or '\\' in path:
            raise ValueError('Task API path must be origin-relative')
        data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
        path = canonical_task_path(path)
        req = urllib.request.Request(self.api_url + path, data=data, method=method.upper(),
            headers={'X-Azimuth-Task': lease['token'], **({'Content-Type': 'application/json'} if data is not None else {})})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        timeout = 86400 if method.upper() == 'POST' and path == '/v1/events/wait' else _HOST_CALL_TIMEOUT_SECONDS
        return opener.open(req, timeout=timeout)

    def request(self, method, path, body=None, *, lease=None):
        import urllib.error
        lease = self.lease() if lease is None else lease
        try:
            with self._open_task_response(lease, method, path, body) as response:
                return response.read().decode(), False
        except urllib.error.HTTPError as error:
            with error:
                return f'HTTP {error.code}: ' + error.read().decode(errors='replace'), True

    def _turn_grant(self, lease):
        """Validate the exact token on its HTTP surface, then read its signed layout."""
        _body, failed = self.request('GET', '/v1/grant?include_catalog=false', lease=lease)
        if failed:
            raise PermissionError('Task surface no longer available')
        from azimuthd.core.authority.task_authority import historical_grant

        with closing(sqlite3.connect(self.database.as_uri() + '?mode=ro', uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute('BEGIN')
            row = db.execute("""SELECT 1 FROM leases l JOIN turns t
                ON t.turn_id=l.task_id AND t.session_id=l.session_id
                WHERE l.token=? AND l.session_id=? AND l.task_id=?
                AND l.active=1 AND l.expires>? AND t.state='running'""",
                (lease['token'], self.session_id, lease['task_id'], time.time())).fetchone()
            if row is None:
                raise PermissionError('Task surface no longer available')
            return historical_grant(db, self.session_id, lease['task_id'])

    @staticmethod
    def _sniff_image_mime(path: Path) -> str:
        from azimuthd.core.authority.grants.files import sniff_image_mime_path
        return sniff_image_mime_path(path, allow_missing=True)

    def images(self, *, lease=None):
        lease = self.lease() if lease is None else lease
        grant = self._turn_grant(lease)
        if not grant.has_surface('self_chat') or not grant.allows('read'):
            raise PermissionError('Task inputs unavailable')
        images = []
        with closing(sqlite3.connect(self.database.as_uri() + '?mode=ro', uri=True)) as db:
            for row in db.execute('SELECT parts FROM inbox WHERE session_id=? AND turn_id=? ORDER BY created,rowid',
                                  (self.session_id, lease['task_id'])):
                images.extend(p for p in json.loads(row[0]) if p.get('kind') == 'image' and p.get('path'))
        context = json.loads(lease['context'])
        known = {str(Path(p['path']).resolve()) for p in images if not p['path'].startswith('asset://')}
        for path in context.get('transfer_inputs', {}):
            if path.startswith('asset://'):
                continue  # Logical attachment IDs come from verified inbox parts; never stat them as paths.
            mime = self._sniff_image_mime(Path(path))
            if mime.startswith('image/') and str(Path(path).resolve()) not in known:
                images.append({'kind': 'image', 'path': path, 'name': Path(path).name, 'media_type': mime})
        return images

    def _bound_session(self):
        # tools/list can arrive before the first active turn.
        try:
            with closing(sqlite3.connect(self.database.as_uri()+'?mode=ro', uri=True)) as db:
                row = db.execute('SELECT data FROM sessions WHERE session_id=?', (self.session_id,)).fetchone()
        except sqlite3.Error:
            row = None
        return json.loads(row[0]) if row else {}

    def bound_platform(self):
        return self._bound_session().get('target', {}).get('platform')

    def _workspace_argv(self, lease, grant, argv, *, pin):
        from azimuthd.core.isolation.workspace import grant_layout, workspace_command
        if not self.executions or not grant.allows('workspace_exec'):
            raise PermissionError('Workspace execution authority is unavailable')
        if not argv or not all(isinstance(arg, str) and '\0' not in arg for arg in argv):
            raise ValueError('expected a workspace command')
        session = self.lease_session(lease)
        environment = {
            'AZIMUTH_TASK_TOKEN': lease['token'],
            'AZIMUTH_HOST_OPS': '1' if grant.allows('host_ops') else '0',
        }
        root = Path(session['workspace']).resolve(strict=True)
        layout = grant_layout(grant, root, data_root=self.exposure.get('workspace_data_dir'))
        generated = None
        if grant.network.egress_mode == 'netns_socket_proxy':
            from azimuthd.core.authority.grants.files.authority import generated_root
            generated = generated_root(session['config'], session.get('harness'), session.get('native_session_id'))
        return workspace_command(grant, layout, root, argv, api=self.exposure['workspace_api'],
                                 gateway=self.exposure['workspace_gateway'], environment=environment,
                                 python_root=self.exposure.get('workspace_python'), generated=generated,
                                 pin=pin)

    def _execution_authorized(self, owner):
        import urllib.error
        import urllib.request

        try:
            lease = self.lease()
        except ValueError:
            return False
        if (lease['task_id'], lease['token']) != owner:
            return False
        # A valid ledger lease alone does not revive a revoked surface.
        request = urllib.request.Request(
            self.api_url + '/v1/grant?include_catalog=false', headers={'X-Azimuth-Task': lease['token']})
        try:
            with urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect()).open(request, timeout=2):
                return True
        except urllib.error.HTTPError as exc:
            return exc.code not in {401, 403, 404, 410}
        except urllib.error.URLError as exc:
            # A closed listener is not recoverable at this pinned origin.
            # A slow response, on the other hand, is not lease revocation.
            return not isinstance(exc.reason, ConnectionRefusedError)
        except TimeoutError:
            return True

    async def workspace_exec(self, argv=None, *, exec_id=None, wait_seconds=20, stdout_offset=0,
                             stderr_offset=0, read_bytes=30000, cancel=False):
        if not self.executions or (argv is None) == (exec_id is None) or (cancel and not exec_id):
            raise ValueError('Provide argv to start or exec_id to continue or cancel')
        lease = self.lease()
        from asyncio import to_thread
        grant = await to_thread(self._turn_grant, lease)
        if not grant.allows('workspace_exec'):
            raise PermissionError('Workspace execution authority is unavailable')
        if argv is not None:
            if not math.isfinite(wait_seconds) or wait_seconds < 0 or min(stdout_offset, stderr_offset) < 0 or not 1 <= read_bytes <= 65536:
                raise ValueError('invalid wait time or output range')
            with ExitStack() as stack:
                descriptors = []

                def pin(fd):
                    stack.callback(os.close, fd)
                    descriptors.append(fd)
                    return str(fd)

                command = self._workspace_argv(lease, grant, argv, pin=pin)
                exec_id = await self.executions.start(command, lease, pass_fds=tuple(descriptors))
        result = await self.executions.snapshot(exec_id, lease, wait_seconds=wait_seconds, stdout_offset=stdout_offset,
                                                stderr_offset=stderr_offset, read_bytes=read_bytes, cancel=cancel)
        return json.dumps(result, ensure_ascii=False), result['exit_code'] not in (0, None) and not cancel

    def plugin(self, command, args):
        unavailable = ('Tool is not available in this context', True)
        try:
            lease = self.lease()
            grant = self._turn_grant(lease)
            if grant.managed_origin:
                # Adapter operations are not host executables. Their handler
                # resolves the operation and checks both the grant and live policy.
                return self.request('POST', '/v1/operation',
                                    {'operation': 'plugin.' + command, 'payload': {'args': args}},
                                    lease=lease)
            from azimuthd.core.capabilities.plugins.plugin_support import registry
            from azimuthd.core.capabilities.plugins.plugins.registry import available

            session = self.lease_session(lease)
            cfg = session['config']
            catalog = registry(cfg)
            if catalog is None:
                return unavailable
            entry = next(
                ((p, form, spec) for p in catalog.read_index() if p['enabled']
                 for form, spec in catalog.forms(p)
                 if form.matches(command, args) and available(grant, form)), None
            )
            if entry is None:
                return unavailable
            plugin, form, spec = entry
            ingress = self._ingress(cfg)
            service = catalog.service_for_form(plugin, form)
            if service is not None:
                if not service or not grant.allows_service(service):
                    return unavailable
                if not ingress:
                    return 'This task has no published-service ingress configured', True
        except (OSError, ValueError, TypeError, KeyError, sqlite3.Error):
            return unavailable

        try:
            workspace = Path(session['workspace']).resolve(strict=True)
            executable = Path(spec['target'])
            if command != spec['bin']:
                paths = (catalog.plugin_bin / 'public', catalog.plugin_bin / 'private')
                executable = next((path / command for path in paths if (path / command).is_symlink()
                                   and (path / command).resolve() == executable), executable)
            env = {
                'PATH': '/usr/bin:/bin',
                'LANG': 'C.UTF-8',
                'PYTHONDONTWRITEBYTECODE': '1',
                'AZIMUTH_TASK_TOKEN': lease['token'],
                'AZIMUTH_TASK_API_URL': self.api_url,
                'AZIMUTH_HOST_OPS': '1' if grant.allows('host_ops') else '0',
                'AZIMUTH_PLUGIN_WORKSPACE': str(workspace),
            }
            if ingress:
                env['AZIMUTH_PUBLISHED_INGRESS'] = ingress
            with executable.open('rb') as program:
                needs_python = program.read(2) != b'#!' and executable.resolve().suffix == '.py'
            interpreter = [sys.executable, '-I', '-B'] if needs_python else []
            command_line = [*interpreter, str(executable), *args]
            process = subprocess.run(
                command_line, cwd=workspace, env=env,
                stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False,
                timeout=_HOST_CALL_TIMEOUT_SECONDS,
            )
        except (OSError, ValueError, subprocess.TimeoutExpired):
            return 'Tool could not run in this context', True
        if process.returncode not in (0, 2, 3):
            return 'Tool could not run in this context', True
        return (process.stdout if process.returncode == 0 else process.stderr), process.returncode != 0

    def _ingress(self, cfg):
        if self.exposure:
            return self.exposure.get('host_gateway')
        return cfg.get('service_ingress_url') if cfg.get('service_ingress_available') else None

    async def published_service(
        self,
        path,
        *,
        method='GET',
        query=None,
        json_body=None,
        form=None,
        files=None,
        body_path=None,
        content_type=None,
        timeout_seconds=90,
        raw=False,
    ):
        """Use the current task's configured ingress, without exposing its lease."""
        from asyncio import to_thread
        from azimuthd.core.capabilities.plugins.plugin_support import registry, service_path

        lease = self.lease()
        grant = await to_thread(self._turn_grant, lease)
        session = self.lease_session(lease)
        cfg = session.get('config', {})
        catalog = registry(cfg)
        key = catalog.match_service(service_path(path)) if catalog else None
        if key is None or not grant.allows_service(key):
            raise PermissionError('Service unavailable')
        base_url = self._ingress(cfg)
        if not base_url:
            raise PermissionError('This task has no published-service ingress configured')
        target = session.get('target') or {}
        group_id = str(target.get('channel') or '') or None
        # The legacy transport includes adapter-specific media/cache handling.
        # Resolve it at the optional service call, not at MCP initialization.
        from azimuthd.core.capabilities.plugins.extensions import hook, require_component
        name = 'task.published-service'
        transport = require_component(cfg, name, required=True)
        request_service = hook(transport, name, 'request_service')
        finish_mcp_response = hook(transport, name, 'finish_mcp_response')
        result = await request_service(
            base_url=base_url,
            workspace=Path(session['workspace']),
            path=path,
            method=method,
            query=query,
            json_body=json_body,
            form=form,
            files=files,
            body_path=body_path,
            content_type=content_type,
            timeout_seconds=timeout_seconds,
            headers={'X-Azimuth-Task': lease['token']},
            core_db=self.database,
            group_id=group_id,
        )
        finish_mcp_response(result, path=path, method=method, raw=raw)
        return result

    def _asset_image(self, lease, reference):
        """Stream the logical handle through the bound Core/X asset path."""
        import base64
        import urllib.error
        from azimuthd.tools.inspection.image_signature import sniff_image_mime_bytes

        budget = self.image_budget(lease)
        if budget <= 0:
            raise ValueError('Image exceeds the configured mcp_image_max_bytes budget')
        query = urllib.parse.urlencode({'reference': reference})
        try:
            with self._open_task_response(lease, 'GET', '/v1/media?' + query) as response:
                if int(response.headers.get('Content-Length') or 0) > budget:
                    raise ValueError('Image exceeds the configured mcp_image_max_bytes budget')
                data = response.read(budget + 1)
        except urllib.error.HTTPError as error:
            with error:
                raise ValueError(f'HTTP {error.code}: ' + error.read().decode(errors='replace')) from None
        mime = sniff_image_mime_bytes(data)
        if not mime or len(data) > budget:
            raise ValueError('Asset is not an image or exceeds the image budget')
        return ImageContent(type='image', mimeType=mime, data=base64.b64encode(data).decode('ascii'))

    def historical_image(self, reference):
        lease = self.lease()
        if reference.startswith('asset://'):
            return self._asset_image(lease, reference), None
        grant = self._turn_grant(lease)
        if grant.managed_origin:
            result, failed = self.request('POST', '/v1/operation',
                                          {'operation': 'media.read', 'payload': {'reference': reference}}, lease=lease)
            if failed:
                raise ValueError(result)
            part = next(p for p in json.loads(result)['parts'] if p['kind'] == 'image')
            return ImageContent(type='image', mimeType=part['media_type'], data=part['data']), None
        # Reuse the same bound media endpoint, authorization and transfer budget
        # as an explicit download. The caller cannot supply a local path.
        if not re.match(r'\A-?[0-9]+(?:/[^:{}\s]+)?:[0-9]+(?::|\Z)', reference):
            raise ValueError('Use a historical <msg_id>:<idx> image reference')
        query = urllib.parse.urlencode({'reference': reference})
        result, failed = self.request('GET', '/v1/media?' + query, lease=lease)
        if failed:
            raise ValueError(result)
        parts = json.loads(result).get('parts', [])
        part = next((p for p in parts if p.get('kind') == 'image' and p.get('path')), None)
        if part is None:
            raise ValueError('No image found for this historical media reference')
        mime = self._sniff_image_mime(Path(part['path']))
        if mime.startswith('image/'):
            part = {**part, 'media_type': mime}
        return self.image_content(part, self.image_budget(lease)), part['path']

    def view_image(self, image_index):
        lease = self.lease()
        images = self.images(lease=lease)
        if not 0 <= image_index < len(images):
            raise ValueError(f'image_index must select one of {len(images)} current-task images')
        image = images[image_index]
        if image['path'].startswith('asset://'):
            return self._asset_image(lease, image['path'])
        return self.image_content(image, self.image_budget(lease))

    def image_budget(self, lease=None):
        cfg = self.lease_session(self.lease() if lease is None else lease).get('config', {})
        return int(cfg.get('mcp_image_max_bytes', 16 * 1024 * 1024))

    @staticmethod
    def image_content(part, max_bytes=16 * 1024 * 1024):
        import base64
        import mimetypes

        # The exact admitted filesystem path is used without URL decoding.
        path = Path(part['path'])
        mime = part.get('media_type') or mimetypes.guess_type(path.name)[0] or 'image/png'
        if max_bytes <= 0 or path.stat().st_size > max_bytes:
            raise ValueError('Image exceeds the configured mcp_image_max_bytes budget')
        with path.open('rb') as source:
            data = source.read(max_bytes + 1)
        if len(data) > max_bytes:
            raise ValueError('Image exceeds the configured mcp_image_max_bytes budget')
        return ImageContent(type='image', mimeType=mime, data=base64.b64encode(data).decode())


def server(tools=None):
    mcp = StdioMCP('cortex_task')

    @mcp.tool()
    def help(topic: Literal['overview', 'commands', 'models', 'integrate'] = 'overview') -> CallToolResult:
        """Read filtered Azimuthd capabilities; never changes model, config, or preferences."""
        text, failed = tools.request('GET', '/v1/help?' + urllib.parse.urlencode({'topic': topic}))
        return CallToolResult(content=[TextContent(type='text', text=text)], isError=failed)

    @mcp.tool()
    def preference_read(key: str, revision: int) -> CallToolResult:
        """Read a rule listed in this task's preference projection, at its displayed revision."""
        text, failed = tools.request('POST', '/v1/preferences/read', {'key': key, 'revision': revision})
        return CallToolResult(content=[TextContent(type='text', text=text)], isError=failed)

    @mcp.tool()
    async def plugin(command: str, args: list[str] | None = None) -> CallToolResult:
        """Run an available plugin with CLI arguments.
        See the shared .cortex/plugins/INDEX.md or GET /v1/grant for the current task's additional commands.
        """
        from asyncio import to_thread

        body, failed = await to_thread(tools.plugin, command, args or [])
        return CallToolResult(content=[TextContent(type='text', text=body)], isError=failed)

    @mcp.tool()
    async def request(method: str, path: str, body: dict | str | None = None) -> CallToolResult:
        """Call this task's HTTP API.

        Use GET /v1/docs or the help tool to discover this lease's operations.
        Discover this binding's adapter operations with POST /v1/operation
        and body {"operation":"catalog","payload":{}}.
        Prefer a JSON object as body. A serialized JSON object is also accepted.
        No curl, shell, file or token is needed.
        HTTP errors are tool results: inspect them and continue the user task.
        """
        if isinstance(body, str):
            body = json.loads(body)
            if not isinstance(body, dict):
                raise ValueError('body must encode a JSON object')
        from asyncio import to_thread
        if method.upper() == 'POST' and canonical_task_path(path) == '/v1/events/wait':
            # A thread inside urlopen can hold asyncio.run's executor shutdown
            # for the entire wait after a stdio disconnect. Use cancellable I/O.
            import httpx
            lease = await to_thread(tools.lease)
            async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=86400) as client:
                response = await client.post(tools.api_url + '/v1/events/wait', json=body,
                                             headers={'X-Azimuth-Task': lease['token']})
            failed = not response.is_success
            text = (f'HTTP {response.status_code}: ' + response.content.decode(errors='replace')
                    if failed else response.content.decode())
        else:
            text, failed = await to_thread(tools.request, method, path, body)
        return CallToolResult(content=[TextContent(type='text', text=text)], isError=failed)

    @mcp.tool()
    async def published_service(
        path: str,
        method: str = 'GET',
        query: dict | None = None,
        json_body: dict | list | None = None,
        form: dict | None = None,
        files: dict[str, str] | None = None,
        body_path: str | None = None,
        content_type: str | None = None,
        timeout_seconds: float = 90,
        raw: bool = False,
    ) -> CallToolResult:
        """Call this task's configured published-service ingress, following its installed Skill.

        Include the service prefix in path (e.g. /my-service/v1/query).
        Supports json_body, URL-encoded form, multipart files (field -> existing
        workspace file path), or body_path. Current task authentication is attached
        by the host, not supplied by the model. Some services compact JSON; pass raw=true for the full upstream response. Binary responses return file_path inside the
        workspace. Publication supplies connectivity, not additional action authority.
        """
        result = await tools.published_service(
            path,
            method=method,
            query=query,
            json_body=json_body,
            form=form,
            files=files,
            body_path=body_path,
            content_type=content_type,
            timeout_seconds=timeout_seconds,
            raw=raw,
        )
        return CallToolResult(content=[TextContent(type='text', text=json.dumps(result, ensure_ascii=False))],
                              isError=result['status'] != 'ok')

    @mcp.tool()
    def input_images() -> str:
        """List current-task image indices and names, including downloaded images."""
        return json.dumps([{'image_index': i, 'name': p.get('name', '')}
                           for i, p in enumerate(tools.images())], ensure_ascii=False)

    @mcp.tool()
    def view_image(image_index: int | None = None, reference: str | None = None) -> CallToolResult:
        """See actual image data from an attached image or a same-chat historical reference.

        For history use reference="<msg_id>:<idx>"; for attachments use image_index from input_images (default first image).
        AGY presents this image as a generated native media path: open that exact
        path with native read_file to see the image visually.
        """
        if reference is not None:
            if image_index is not None:
                raise ValueError('Use either reference or image_index')
            image, path = tools.historical_image(reference)
            detail = f' Downloaded local path: {path}' if path else ''
        else:
            image = tools.view_image(0 if image_index is None else image_index)
            detail = ''
        return CallToolResult(content=[TextContent(type='text', text=
            'Image attached. If AGY displays a generated native media path for it, '
            'open that exact path with native read_file to view the image visually.' + detail),
            image])

    platform = tools.bound_platform() if callable(getattr(tools, 'bound_platform', None)) else None
    from azimuthd.core.edge.ports.platform_registry import behavior
    # Extensions invoke their authorized HTTP routes. No room-wide switch
    # removes tools from a persistent native session on an actor's behalf.
    behavior(platform, 'mcp_tools', mcp, request)
    if getattr(tools, 'executions', None) is not None:
        @mcp.tool()
        async def workspace_exec(argv: list[str] | None = None, exec_id: str | None = None,
                                 wait_seconds: float = 20, stdout_offset: int = 0, stderr_offset: int = 0,
                                 read_bytes: int = 30000, cancel: bool = False) -> CallToolResult:
            """Start with argv in the workspace, e.g. ["python3", "-c", "print(42)"].
            Poll, read byte ranges, or cancel by exec_id. Commands survive a response wait.
            """
            body, failed = await tools.workspace_exec(argv, exec_id=exec_id, wait_seconds=wait_seconds,
                stdout_offset=stdout_offset, stderr_offset=stderr_offset, read_bytes=read_bytes, cancel=cancel)
            return CallToolResult(content=[TextContent(type='text', text=body)], isError=failed)
    if tools is None:
        # An unbound instance is introspection only, including direct tools/call.
        def unbound(**_):
            raise ValueError('Tool execution requires a bound task')
        mcp.tools = {name: (unbound, schema) for name, (_, schema) in mcp.tools.items()}
    return mcp


def bound_server(tools):
    """One registration path for both transports, including scoped dispatch."""
    if not tools.exposure:
        return server(tools)
    from azimuthd.core.exposure.discovery import scoped_mcp
    from azimuthd.core.exposure.profile import ExposureProfile
    exposure = tools.exposure
    return scoped_mcp(tools, ExposureProfile(**exposure['profile']), commands=exposure['command_names'],
                      visible_fields=exposure['visible_fields'], routes=exposure['surface_routes'],
                      management_fields=exposure['management_fields'])


def native_args(tools, script=None):
    # The harness is already running Python. Project the exact bound descriptors
    # here so neither initialize nor tools/list needs an interpreter cold start.
    descriptors = [description for _, description in bound_server(tools).tools.values()]
    args = ['mcp-stdio', '--python', sys.executable,
            '--bridge-backend', os.environ.get('AZIMUTH_RT_BACKEND', 'auto')]
    if script:
        args.extend(['--launcher', str(script)])
    return [*args, '--tools', json.dumps(descriptors, ensure_ascii=False, separators=(',', ':'))]


def _worker(tools, operation):
    """Short-lived Python policy hooks. No token or model input in helper argv."""
    import asyncio
    payload = json.load(sys.stdin.buffer)
    if operation == 'list':
        result = [desc for _, desc in bound_server(tools).tools.values()]
    else:
        tools.expected_owner = tuple(payload['owner'])
        if operation == 'exec':
            # stdin is a private duplex socket. EOF on the reply half signals
            # exec; fd pins go directly into bwrap, never via a path re-open.
            reply = os.dup(0)
            try:
                lease = tools.lease()
                def pin(fd):
                    os.set_inheritable(fd, True)
                    return str(fd)
                command = tools._workspace_argv(lease, tools._turn_grant(lease), payload['argv'], pin=pin)
                if not tools._execution_authorized(tools.expected_owner):
                    raise ValueError('Workspace execution authority has ended')
                with open(os.devnull, 'rb') as empty:
                    os.dup2(empty.fileno(), 0)
                os.execv(command[0], command)
            except Exception as exc:
                with os.fdopen(reply, 'wb') as stream:
                    stream.write(str(exc).encode() or b'workspace launch failed')
                raise SystemExit(1) from None
        if operation == 'check':
            result = tools._execution_authorized(tools.expected_owner)
        else:
            result = asyncio.run(bound_server(tools).call(payload['params']))
    json.dump(result, sys.stdout, ensure_ascii=False)


def main():
    parser = _TaskMcpArgumentParser()
    parser.add_argument('--database', required=True)
    parser.add_argument('--session', required=True)
    parser.add_argument('--api-url', required=True)
    parser.add_argument('--exposure', type=json.loads)
    parser.add_argument('--generation')
    parser.add_argument('--python-backend', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--native-worker', choices=('list', 'call', 'check', 'exec'), help=argparse.SUPPRESS)
    args = parser.parse_args()
    readiness_socket = os.environ.pop('AZIMUTHD_TASK_MCP_READINESS_SOCKET', None)
    tools = TaskTools(args.database, args.session, args.api_url, args.exposure, generation=args.generation)
    if args.native_worker:
        return _worker(tools, args.native_worker)
    if args.python_backend:
        # The host selected Python before the harness filtered its environment.
        # Do not rediscover an executable on a different, child-supplied PATH.
        os.environ['AZIMUTH_RT_BACKEND'] = 'python'
    from azimuthd.tools.process.native_runtime import runtime_path
    if binary := runtime_path('mcp-stdio'):
        script = Path(sys.argv[0]).resolve()
        if script.name != 'cortex-task-mcp.py':
            # In a source checkout a -m launch may rely on PYTHONPATH.
            # Keep the policy subprocess isolated even on that path.
            script = Path(__file__).resolve().parents[5] / 'bin' / 'cortex-task-mcp.py'
        launch = native_args(tools, script if script.is_file() else None)
        if readiness_socket:
            launch.extend(['--readiness-socket', readiness_socket])
        os.execv(binary, [binary, *launch, *sys.argv[1:]])
    import asyncio

    async def serve():
        try:
            await bound_server(tools).serve(readiness_socket=readiness_socket)
        finally:
            if tools.executions is not None:
                await tools.executions.close()

    try:
        asyncio.run(serve())
    except (BrokenPipeError, KeyboardInterrupt):
        pass


if __name__ == '__main__':
    main()
