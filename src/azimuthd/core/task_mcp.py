"""Task-bound native MCP transport; reuses Core leases, API and input files.

The agent receives typed tools, not a host shell or a second credentials store.
Persistent native sessions resolve the active turn's existing lease per call.
"""
import argparse
import base64
from contextlib import closing
import json
import mimetypes
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time
from typing import Literal
import urllib.error
import urllib.parse
import urllib.request


from azimuthd.core.mcp_stdio import StdioMCP, CallToolResult, ImageContent, TextContent
from azimuthd.tools.environment import mirror_env


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


_HOST_CALL_TIMEOUT_SECONDS = 150


class TaskTools:
    def __init__(self, database, session_id, api_url):
        self.database = Path(database).resolve()
        self.session_id = session_id
        self.api_url = api_url.rstrip('/')
        origin = urllib.parse.urlsplit(self.api_url)
        if origin.scheme not in {'http', 'https'} or not origin.hostname or origin.username or origin.password or origin.query or origin.fragment:
            raise ValueError('invalid task API origin')

    def lease(self):
        with closing(sqlite3.connect(self.database.as_uri() + '?mode=ro', uri=True)) as db:
            db.row_factory = sqlite3.Row
            row = db.execute('''SELECT l.*, t.target AS turn_target, s.data AS session_data
                FROM leases l JOIN turns t
                ON t.turn_id=l.task_id AND t.session_id=l.session_id
                JOIN sessions s ON s.session_id=l.session_id
                WHERE l.session_id=? AND l.active=1 AND l.expires>? AND t.state='running'
                ORDER BY l.rowid DESC LIMIT 1''', (self.session_id, time.time())).fetchone()
            if not row:
                raise ValueError('No active task lease for this native session')
            return dict(row)

    @staticmethod
    def lease_session(lease):
        session = json.loads(lease['session_data'])
        target = session['target']
        turn = json.loads(lease['turn_target']) if lease['turn_target'] else target
        keys = ('platform', 'channel')
        if any(turn[key] != target[key] for key in keys):
            raise ValueError('Lease target does not match its session')
        return session

    def request(self, method, path, body=None):
        if not path.startswith('/') or path.startswith('//') or '\\' in path:
            raise ValueError('Task API path must be origin-relative')
        lease = self.lease()
        data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
        req = urllib.request.Request(self.api_url + path, data=data, method=method.upper(),
            headers={'X-Cortex-Task': lease['token'], **({'Content-Type': 'application/json'} if data is not None else {})})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        try:
            with opener.open(req, timeout=_HOST_CALL_TIMEOUT_SECONDS) as response:
                return response.read().decode(), False
        except urllib.error.HTTPError as error:
            return f'HTTP {error.code}: ' + error.read().decode(errors='replace'), True

    @staticmethod
    def _sniff_image_mime(path: Path) -> str:
        from azimuthd.core.files import sniff_image_mime_path
        return sniff_image_mime_path(path, allow_missing=True)

    def images(self):
        lease = self.lease()
        images = []
        with closing(sqlite3.connect(self.database.as_uri() + '?mode=ro', uri=True)) as db:
            for row in db.execute('SELECT parts FROM inbox WHERE session_id=? AND turn_id=? ORDER BY created,rowid',
                                  (self.session_id, lease['task_id'])):
                images.extend(p for p in json.loads(row[0]) if p.get('kind') == 'image' and p.get('path'))
        context = json.loads(lease['context'])
        known = {str(Path(p['path']).resolve()) for p in images}
        for path in context.get('transfer_inputs', {}):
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
        session = self._bound_session()
        return session.get('target', {}).get('platform'), 'managed_capabilities' in session.get('config', {})

    def offers_preference_read(self):
        from .managed_actions import private_prompt_unavailable
        cfg = self._bound_session().get('config', {})
        return bool(cfg.get('profile_preferences_file')) and not (
            private_prompt_unavailable(cfg) or cfg.get('isolated_context')
            or cfg.get('context_profile') in ('isolated_review', 'minimal')
        )

    def plugin(self, command, args):
        from azimuthd.core.plugin_registry import call
        unavailable = ('Tool is not available in this context', True)
        try:
            lease = self.lease()
            session = self.lease_session(lease)
            if 'managed_capabilities' in session.get('config', {}) or json.loads(lease['context']).get('origin_lease'):
                return self.request('POST', '/cortex/v1/operation',
                                    {'operation': 'plugin.' + command, 'payload': {'args': args}})
            catalog = call(session.get('config'), 'host_tool_registry')
            if catalog is None:
                return unavailable
            target = session['target']
            platform, channel = target['platform'], target['channel']
            identity = f'{platform}:{channel}'
            cfg = session.get('config', {})
            tier = catalog.tier_from_config(cfg)
            policy = catalog.read_policy()
            entry = next(((p, e) for p, e in catalog.commands(catalog.read_index())
                          if command in (e['bin'], *e['aliases'])), None)
            if entry is None:
                return unavailable
            plugin, spec = entry
            if not catalog.authorize_plugin(plugin, controller_id=identity, tier=tier,
                                            command=command, args=args, policy=policy)[0]:
                return unavailable
            if plugin['runtime']['kind'] == 'daemon' and not (
                cfg.get('service_ingress_available') and cfg.get('service_ingress_url')
            ):
                return 'This task has no published-service ingress configured', True
        except (OSError, ValueError, TypeError, KeyError, sqlite3.Error):
            return unavailable

        try:
            workspace = Path(session['workspace']).resolve(strict=True)
            executable = Path(spec['target'])
            if command != spec['bin']:
                paths = (catalog.plugin_bin / 'controllers' / identity, catalog.plugin_bin / 'public', catalog.plugin_bin / 'private')
                executable = next((path / command for path in paths if (path / command).is_symlink()
                                   and (path / command).resolve() == executable), executable)
            env = {
                'PATH': '/usr/bin:/bin',
                'LANG': 'C.UTF-8',
                'PYTHONDONTWRITEBYTECODE': '1',
            }
            for key, value in {
                'AZIMUTH_TASK_TOKEN': lease['token'],
                'AZIMUTH_PLUGIN_WORKSPACE': str(workspace),
                'AZIMUTH_PUBLIC_SESSION': '1' if tier == 'public' else '0',
                'AZIMUTH_CALLER_PLATFORM': platform,
                'AZIMUTH_CALLER_CHANNEL': channel,
                'AZIMUTH_CALLER_CONTROLLER': identity,
                'AZIMUTH_CALLER_TIER': tier,
            }.items():
                mirror_env(env, key, value)
            if cfg.get('service_ingress_url'):
                mirror_env(env, 'AZIMUTH_PUBLISHED_INGRESS', cfg['service_ingress_url'])
            with executable.open('rb') as program:
                needs_python = program.read(2) != b'#!' and executable.resolve().suffix == '.py'
            interpreter = [sys.executable, '-I', '-B'] if needs_python else []
            process = subprocess.run(
                [*interpreter, str(executable), *args], cwd=workspace, env=env,
                stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False,
                timeout=_HOST_CALL_TIMEOUT_SECONDS,
            )
        except (OSError, ValueError, subprocess.TimeoutExpired):
            return 'Tool could not run in this context', True
        if process.returncode not in (0, 2, 3):
            return 'Tool could not run in this context', True
        return (process.stdout if process.returncode == 0 else process.stderr), process.returncode != 0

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
        lease = self.lease()
        session = self.lease_session(lease)
        cfg = session.get('config', {})
        if not cfg.get('service_ingress_available') or not cfg.get('service_ingress_url'):
            raise PermissionError('This task has no published-service ingress configured')
        target = session.get('target') or {}
        group_id = str(target.get('channel') or '') or None
        from azimuthd.core.plugin_registry import call
        catalog = call(session.get('config'), 'host_tool_registry')
        if catalog is not None:
            decoded = urllib.parse.unquote(urllib.parse.urlsplit(path).path)
            # Match decoded paths as ingress does; forbid ambiguous path traversal
            # at this trust boundary, before passing to the upstream HTTP client.
            if decoded.startswith('//') or '\\' in decoded or any(
                part in {'.', '..'} for part in decoded.split('/')
            ):
                raise ValueError('path must be relative to the published ingress')
            publications = ((p['runtime']['ingress']['mount'].rstrip('/'), p)
                            for p in catalog.read_index() if p['runtime']['kind'] == 'daemon')
            match = max(((mount, p) for mount, p in publications
                         if decoded == mount or decoded.startswith(mount + '/')),
                        key=lambda entry: len(entry[0]), default=None)
            if match is not None:
                _, plugin = match
                identity = f"{target['platform']}:{target['channel']}"
                # Raw HTTP calls have no CLI subcommand to authorize.
                if plugin.get('operations') or not catalog.authorize_plugin(
                    plugin, controller_id=identity, tier=catalog.tier_from_config(cfg),
                    policy=catalog.read_policy(),
                )[0]:
                    raise PermissionError('Tool is not available in this context')
        # The legacy transport includes adapter-specific media/cache handling.
        # Resolve it at the optional service call, not at MCP initialization.
        from azimuthd.core.extensions import hook, require_component
        name = 'task.published-service'
        transport = require_component(cfg, name, required=True)
        request_service = hook(transport, name, 'request_service')
        finish_mcp_response = hook(transport, name, 'finish_mcp_response')
        result = await request_service(
            base_url=cfg['service_ingress_url'],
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
            headers={'X-Cortex-Task': lease['token']},
            core_db=self.database,
            group_id=group_id,
        )
        finish_mcp_response(result, path=path, method=method, raw=raw)
        return result

    def historical_image(self, reference):
        if self.bound_platform()[1]:
            result, failed = self.request('POST', '/cortex/v1/operation',
                                          {'operation': 'media.read', 'payload': {'reference': reference}})
            if failed:
                raise ValueError(result)
            part = next(p for p in json.loads(result)['parts'] if p['kind'] == 'image')
            return ImageContent(type='image', mimeType=part['media_type'], data=part['data']), None
        # Reuse the same bound media endpoint, authorization and transfer budget
        # as an explicit download. The caller cannot supply a local path.
        if not re.match(r'\A-?[0-9]+(?:/[^:{}\s]+)?:[0-9]+(?::|\Z)', reference):
            raise ValueError('Use a historical <msg_id>:<idx> image reference')
        query = urllib.parse.urlencode({'reference': reference})
        result, failed = self.request('GET', '/cortex/v1/media?' + query)
        if failed:
            raise ValueError(result)
        parts = json.loads(result).get('parts', [])
        part = next((p for p in parts if p.get('kind') == 'image' and p.get('path')), None)
        if part is None:
            raise ValueError('No image found for this historical media reference')
        mime = self._sniff_image_mime(Path(part['path']))
        if mime.startswith('image/'):
            part = {**part, 'media_type': mime}
        return self.image_content(part, self.image_budget()), part['path']

    def view_image(self, image_index):
        images = self.images()
        if not 0 <= image_index < len(images):
            raise ValueError(f'image_index must select one of {len(images)} current-task images')
        return self.image_content(images[image_index], self.image_budget())

    def image_budget(self):
        cfg = self.lease_session(self.lease()).get('config', {})
        return int(cfg.get('mcp_image_max_bytes', 16 * 1024 * 1024))

    @staticmethod
    def image_content(part, max_bytes=16 * 1024 * 1024):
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
        text, failed = tools.request('GET', '/cortex/v1/help?' + urllib.parse.urlencode({'topic': topic}))
        return CallToolResult(content=[TextContent(type='text', text=text)], isError=failed)

    if callable(getattr(tools, 'offers_preference_read', None)) and tools.offers_preference_read():
        @mcp.tool()
        def preference_read(key: str, revision: int) -> CallToolResult:
            """Read a rule listed in this task's preference projection, at its displayed revision."""
            text, failed = tools.request('POST', '/v1/preferences/read', {'key': key, 'revision': revision})
            return CallToolResult(content=[TextContent(type='text', text=text)], isError=failed)

    @mcp.tool()
    async def plugin(command: str, args: list[str] | None = None) -> CallToolResult:
        """Run an available Cortex plugin with normal CLI arguments; see .cortex/plugins/INDEX.md."""
        from asyncio import to_thread

        body, failed = await to_thread(tools.plugin, command, args or [])
        return CallToolResult(content=[TextContent(type='text', text=body)], isError=failed)

    @mcp.tool()
    def request(method: str, path: str, body: dict | None = None) -> CallToolResult:
        """Call this task's HTTP API. See GET /cortex/v1/docs for less common operations.

        Discover this binding's adapter operations with POST /cortex/v1/operation
        and body {"operation":"catalog","payload":{}}.
        Pass JSON as body directly; no curl, shell, file or token is needed.
        HTTP errors are tool results: inspect them and continue the user task.
        """
        text, failed = tools.request(method, path, body)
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

    platform, managed = (tools.bound_platform() if callable(getattr(tools, 'bound_platform', None))
                         else (None, False))
    from .platform_registry import supports
    if not managed:
        from .platform_registry import behavior
        behavior(platform, 'mcp_tools', mcp, request)
    if managed:
        for name in ('published_service', 'input_images', 'view_image'):
            del mcp.tools[name]

        @mcp.tool()
        def view_image(reference: str) -> CallToolResult:
            """See an image by the opaque reference issued by this conversation's adapter."""
            image, _ = tools.historical_image(reference)
            return CallToolResult(content=[image])
    if tools is None:
        # An unbound instance is introspection only, including direct tools/call.
        def unbound(**_):
            raise ValueError('Tool execution requires a bound task')
        mcp.tools = {name: (unbound, schema) for name, (_, schema) in mcp.tools.items()}
    return mcp


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--database', required=True)
    parser.add_argument('--session', required=True)
    parser.add_argument('--api-url', required=True)
    args = parser.parse_args()
    server(TaskTools(args.database, args.session, args.api_url)).run(transport='stdio')


if __name__ == '__main__':
    main()
