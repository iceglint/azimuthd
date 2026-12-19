"""Create a Codex thread from one verified native message, not a Slack transcript."""
import asyncio
from dataclasses import dataclass
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.harnesses.codex.app_server import AsyncJsonlAppServer
from azimuthd.harnesses.common.common import MARKER, environment
from azimuthd.harnesses.common.custom_provider import codex_launch_command, codex_route_provider, upstream_model_id


@dataclass(frozen=True)
class MessagePoint:
    """A trusted Inbox marker or a native assistant item in its native turn."""
    input_id: str = ''
    turn_id: str = ''
    turn_input_ids: tuple[str, ...] = ()
    assistant_id: str = ''
    assistant_text: str = ''

    def __post_init__(self):
        if bool(self.input_id) == bool((self.turn_id or self.turn_input_ids) and (
            self.assistant_id or self.assistant_text
        )):
            raise ValueError('requires exactly one user or assistant boundary')


def _input_end(content, input_id):
    """Cortex's Codex adapter sends one distinct text block per input, with its media."""
    blocks = [(index, MARKER.findall(block.get('text', ''))) for index, block in enumerate(content)
              if isinstance(block.get('text'), str)]
    selected = [(index, markers) for index, markers in blocks if input_id in markers]
    if not selected:
        return None
    if len(selected) != 1 or selected[0][1] != [input_id]:
        raise CortexError('fork_input_not_separable', category='routing')
    index = selected[0][0]
    return next((i for i, markers in blocks if i > index and markers), len(content))


def _matches(item, point):
    if item.get('type') != 'message':
        return None
    content = item.get('content') or []
    if point.input_id and item.get('role') == 'user':
        return _input_end(content, point.input_id)
    if point.input_id or item.get('role') != 'assistant':
        return None
    if point.assistant_id and item.get('id') != point.assistant_id:
        return None
    if point.assistant_text:
        text = ''.join(block.get('text', '') for block in content if block.get('type') == 'output_text')
        if text != point.assistant_text:
            return None
    return len(content)


def write_prefix(source, destination, native_id, point, *, revoked_values=(), seed_id=None):
    """Copy the read-only native prefix and remove only known Cortex lease values.

    We continue scanning the snapshot after writing its candidate prefix so a
    repeated user marker or duplicated historical assistant match is rejected.
    A partial final JSONL line may be an in-flight write; it isn't history yet.
    """
    found = False
    turn_id = None
    admitted_turns = set()
    with Path(source).open('r', encoding='utf-8') as original, Path(destination).open('x', encoding='utf-8') as prefix:
        for index, line in enumerate(original):
            if not line.endswith('\n'):
                break
            row = json.loads(line)
            kind, data = row.get('type'), row.get('payload') or {}
            if index == 0 and (kind != 'session_meta' or data.get('id') != native_id):
                raise CortexError('fork_native_identity_changed', category='harness')
            detached = index == 0 and seed_id is not None
            if detached:
                # An indexed paginated ID is authoritative to app-server:
                # passing it with a temporary path either rejects the path or
                # would address the full parent store, not this prefix.
                data['id'] = seed_id
                if 'session_id' in data:
                    data['session_id'] = seed_id
                data.pop('history_mode', None)
            if kind == 'event_msg':
                if data.get('type') == 'task_started':
                    turn_id = data.get('turn_id')
                elif data.get('type') in ('task_complete', 'turn_aborted'):
                    turn_id = None
            if (kind == 'response_item' and turn_id and not point.input_id and not point.turn_id
                    and data.get('role') == 'user'):
                text_blocks = (b.get('text', '') for b in (data.get('content') or []))
                if any(set(MARKER.findall(t)) & set(point.turn_input_ids)
                       for t in text_blocks if isinstance(t, str)):
                    admitted_turns.add(turn_id)
            in_turn = (turn_id == point.turn_id if point.turn_id else
                       not point.turn_input_ids or turn_id in admitted_turns)
            end = _matches(data, point) if kind == 'response_item' and in_turn else None
            if end is not None:
                if found:
                    raise CortexError('fork_native_point_ambiguous', category='routing')
                data['content'] = data['content'][:end]
            if not found:
                serialized = line if end is None and not detached else json.dumps(row, ensure_ascii=False) + '\n'
                for value in revoked_values:
                    if value:
                        serialized = serialized.replace(value, '[expired or parent Cortex lease]')
                prefix.write(serialized)
            if end is not None:
                found = True
    if not found:
        raise CortexError('fork_native_point_unconfirmed', category='harness', retryable=True)


async def fork(session, point, *, revoked_values=(), server_factory=AsyncJsonlAppServer):
    """Use the installed native thread/fork(path) protocol to persist a new ID."""
    from azimuthd.harnesses.common.credential_binder import open_native_history
    async with open_native_history(session) as bound:
        return await _fork_bound(bound, point, revoked_values=revoked_values, server_factory=server_factory)


async def _fork_bound(session, point, *, revoked_values, server_factory):
    cfg = session.config
    env = environment(session)
    if not session.native_session_id or not env.get('CODEX_HOME'):
        raise CortexError('fork_missing_native_binding', category='routing')
    model = upstream_model_id(cfg.get('model'), codex_route_provider(cfg))
    if not model:
        raise CortexError('fork_missing_native_model', category='routing')
    server = server_factory(codex_launch_command(cfg, env), cwd=session.workspace, env=env)
    try:
        await server.start()
        await server.initialize()
        binding = await server.request('thread/read', {'threadId': session.native_session_id, 'includeTurns': False})
        source = Path(binding['thread']['path']).resolve(strict=True)
        if not source.is_relative_to(Path(env['CODEX_HOME']).resolve()):
            raise CortexError('fork_native_path_outside_home', category='harness')
        with TemporaryDirectory(prefix='cortex-codex-fork-') as directory:
            piece = Path(directory) / 'native.jsonl'
            # TemporaryDirectory is mode 0700. The snapshot is destroyed even if
            # the native request fails; the parent is never opened for writing.
            seed_id = str(uuid4())
            await asyncio.to_thread(write_prefix, source, piece, session.native_session_id, point,
                                    revoked_values=tuple(revoked_values), seed_id=seed_id)
            params = {'threadId': seed_id, 'path': str(piece), 'model': model,
                      'cwd': session.workspace, 'approvalPolicy': cfg.get('approval_policy', 'never'),
                      'ephemeral': False, 'excludeTurns': True}
            if not cfg.get('codex_permission_profile'):
                params['sandbox'] = cfg.get('sandbox') or 'danger-full-access'
            result = await server.request('thread/fork', params, timeout=60)
        child = result.get('thread', {})
        new_id = child.get('id')
        if not new_id or new_id == session.native_session_id or result.get('model') != model:
            raise CortexError('fork_native_identity_or_model_mismatch', category='harness')
        return new_id
    finally:
        await server.close()
