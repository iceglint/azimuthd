"""Task-bound search and verified native QQ quote planning; no wire writes."""
from __future__ import annotations

import asyncio
from contextlib import closing
from dataclasses import asdict, dataclass
import json
import math
from pathlib import Path
import re
import sqlite3
from types import SimpleNamespace
from typing import Literal

import httpx
from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, ValidationError

from azimuthd.core.edge.ports.contracts import CortexError, Part, Target, signed_message_id
from azimuthd.core.custody.outbox import Egress
from azimuthd.surfaces.qq.product.archive_history import ARCHIVE_DB, NAMESPACE
from azimuthd.surfaces.qq.product.forward_recovery import call
from azimuthd.surfaces.qq.product.operations import FORWARD_DENIED, FORWARD_KEY_PREFIX, FORWARD_PART_PREFIX

from azimuthd.surfaces.qq.product.task_grant import authorize, field


def denied():
    return HTTPException(403, detail={'code': FORWARD_DENIED})


class Search(BaseModel):
    model_config = ConfigDict(extra='forbid')
    source_group_id: str | int
    query: str = ''
    before: FiniteFloat | None = None
    after: FiniteFloat | None = None
    cursor: str | None = None
    limit: int = Field(default=20, ge=1, le=100)


class SearchItem(BaseModel):
    message_id: str
    timestamp: float
    sender_id: str | None
    sender_name: str = Field(description='Archived display name in the source group; empty when unavailable')
    sender_nickname: str = Field(description='Archived account nickname; empty when unavailable')
    preview: str
    attachment_types: list[str]


class SearchResult(BaseModel):
    status: Literal['ok'] = 'ok'
    source_group_id: str
    messages: list[SearchItem]
    next_cursor: str | None


class Quote(BaseModel):
    model_config = ConfigDict(extra='forbid')
    source_group_id: str | int
    message_ids: list[str | int] = Field(min_length=1)
    request_key: str = Field(min_length=1)


OPERATIONS = {'forward.search': Search, 'forward.quote': Quote}


@dataclass(frozen=True)
class Caller:
    session_id: str
    turn_id: str
    target: Target
    actor: str
    inbound_ids: tuple[str, ...]
    grant: object


def caller(store, token):
    """Require one attributable human across every input currently in the turn."""
    from azimuthd.core.custody.inbox.surface_control import running_bound_turn, turn_inputs_in_admission_order
    try:
        lease, session, grant = authorize(store, token)
        turn_id = lease['task_id']
        turn = running_bound_turn(store, session.session_id, turn_id)
        if not turn or not grant.allows('qq.forward'):
            raise denied()
        target = Target(**json.loads(turn['target'])) if turn['target'] else session.target
        if target != session.target:
            raise denied()
        rows = turn_inputs_in_admission_order(store, session.session_id, turn_id)
        actors, inbound = set(), []
        for row in rows:
            ctx = json.loads(row['source_context'] or '{}')
            mid = signed_message_id(ctx.get('source_message_id'))
            if (row['kind'] != 'user' or row['state'] != 'processing' or 'qq:' + str(row['actor']) != grant.prompt_profile.actor
                    or not mid or row['source_key'] != f'qq:{target.channel}:{mid}'
                    or ctx.get('message_namespace') != NAMESPACE
                    or ctx.get('origin') not in (None, 'qq')
                    or not row['target'] or Target(**json.loads(row['target'])) != target):
                raise denied()
            actors.add(row['actor'])
            inbound.append(mid)
        if len(actors) != 1:
            raise denied()
        return Caller(session.session_id, turn_id, target, actors.pop(), tuple(inbound), grant)
    except (HTTPException, PermissionError, KeyError, TypeError, ValueError):
        raise denied() from None


class Archive:
    """Single message-ID gateway namespace, read-only, scoped to one authorized source."""

    def __init__(self, group, path=ARCHIVE_DB):
        self.group = str(group)
        self.uri = Path(path).resolve().as_uri() + '?mode=ro'

    def _read(self, sql, args):
        with closing(sqlite3.connect(self.uri, uri=True, timeout=5)) as db:
            db.row_factory = sqlite3.Row
            return list(map(dict, db.execute(sql, args)))

    async def lookup(self, mid):
        rows = await asyncio.to_thread(self._read, '''
            SELECT message_id, sender_id, timestamp,
                   json_extract(metadata, '$.qq_real_seq_v1') AS seq,
                   json_extract(metadata, '$.role') AS role,
                   json_extract(metadata, '$.source') AS source
            FROM messages
            WHERE message_namespace=? AND chat_id=? AND message_id=? AND message_type='group'
            ''', (NAMESPACE, self.group, mid))
        return rows[0] if rows else None

    async def search(self, req):
        where = ["message_namespace=?", "chat_id=?", "message_type='group'", "message_id IS NOT NULL"]
        args = [NAMESPACE, self.group]
        for stamp, op in ((req.before, '<'), (req.after, '>')):
            if stamp is not None:
                where.append(f'timestamp {op} ?')
                args.append(stamp)
        if req.cursor:
            try:
                stamp, mid = req.cursor.split(':')
                stamp, mid = float(stamp), signed_message_id(mid)
                if not math.isfinite(stamp) or not mid:
                    raise ValueError()
            except ValueError:
                raise HTTPException(422, detail={'code': 'forward_invalid_cursor'}) from None
            where.append('(timestamp,message_id) < (?,?)')
            args.extend((stamp, mid))
        # Never search or return hydrated text of forward cards, attachment URLs
        # or the rendered body of a reply. Text here is literal source message text.
        if req.query.strip():
            where.append("""EXISTS (SELECT 1 FROM json_each(metadata,'$.parts') p
                WHERE json_extract(p.value,'$.type')='text'
                  AND instr(lower(json_extract(p.value,'$.text')),lower(?))>0)""")
            args.append(req.query.strip())
        rows = await asyncio.to_thread(self._read, '''
            SELECT message_id, timestamp, sender_id, sender_name,
                   json_extract(metadata,'$.sender_nickname') AS sender_nickname,
                   json_extract(metadata,'$.parts') AS parts
            FROM messages WHERE ''' + ' AND '.join(where) +
            ' ORDER BY timestamp DESC,message_id DESC LIMIT ?', (*args, req.limit + 1))
        cursor = None
        if len(rows) > req.limit:
            last = rows[req.limit - 1]
            cursor = f"{last['timestamp']}:{last['message_id']}"
        messages = []
        for row in rows[:req.limit]:
            parts = json.loads(row['parts'] or '[]')
            preview = ' '.join(str(p.get('text') or '') for p in parts if p.get('type') == 'text')
            messages.append(SearchItem(
                message_id=row['message_id'], timestamp=row['timestamp'], sender_id=row['sender_id'],
                sender_name=_redact_links(row['sender_name']), sender_nickname=_redact_links(row['sender_nickname']),
                preview=_redact_links(preview)[:240],
                attachment_types=sorted({p['type'] for p in parts if p.get('type') not in (None, 'text')})))
        return SearchResult(source_group_id=self.group, messages=messages, next_cursor=cursor).model_dump()


def _redact_links(value):
    return re.sub(r'https?://[^\s]+', '[链接]', value, flags=re.I) if isinstance(value, str) else ''



def _int(value):
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return 0


def identity(row):
    if not isinstance(row, dict):
        return None
    return {
        'group_id': str(row.get('group_id') or ''),
        'message_id': signed_message_id(row.get('message_id')),
        'seq': _int(row.get('message_seq')),
        'sender_id': str(row.get('user_id') or (row.get('sender') or {}).get('user_id') or ''),
        'time': _int(row.get('time')),
    }


def _project(row, archive_row, group, bot_id=None):
    observed = identity(row)
    if (not observed or row.get('message_type') != 'group' or not isinstance(row.get('message'), list)
            or not observed['seq'] or not observed['sender_id'] or not observed['time']):
        return None
    archived = {
        'group_id': group, 'message_id': archive_row['message_id'], 'seq': _int(archive_row['seq']),
        'sender_id': str(archive_row['sender_id'] or ''), 'time': int(archive_row['timestamp']),
    }
    # Gateway-recorded bot sends have no sender/seq yet but are recorded
    # against the actual wire ID and local send time. Accept only the
    # configured bot's own get_msg row and the gateway's outbound marker.
    if (not archived['sender_id'] and archive_row.get('role') == 'assistant'
            and archive_row.get('source') == 'api/outbound/send'
            and observed['sender_id'] == bot_id):
        archived['sender_id'] = bot_id
        archived['seq'] = observed['seq']
    return observed if observed == archived else None


def _payload_signature(parts):
    """Comparable native content. Unknown/non-preserved parts fail closed."""
    if not isinstance(parts, list):
        return None
    fields = {'text': 'text', 'image': 'file', 'at': 'qq', 'face': 'id', 'forward': 'id'}
    result = []
    for part in parts:
        if not isinstance(part, dict):
            return None
        kind = part.get('type')
        if kind == 'reply':
            # Reply IDs can be rewritten or dropped; they prove no provenance.
            continue
        data = part.get('data')
        if kind not in fields or not isinstance(data, dict):
            return None
        value = data.get(fields[kind])
        if not isinstance(value, (str, int)) or not str(value).strip():
            return None
        result.append((kind, str(value)))
    return tuple(result) or None


async def plan(archive, read, ids, *, bot_id=None):
    """Return the ordered canonical ID plan; never use a nested node ID as a locator."""
    # Verify *all* submitted IDs in source before making any backend call.
    archived = {}
    for mid in dict.fromkeys(ids):
        row = await archive.lookup(mid)
        if row is None:
            raise denied()
        archived[mid] = row

    cache = {}

    async def verified(entry):
        mid = entry['message_id']
        if mid not in cache:
            body = await read('get_msg', {'message_id': int(mid)})
            ident = _project(body, entry, archive.group, bot_id)
            cache[mid] = (ident, body['message']) if ident else None
        return cache[mid]

    originals = {mid: await verified(entry) for mid, entry in archived.items()}
    if not all(originals.values()):
        # A collision, missing ID and original in a different group have one surface.
        raise denied()

    selected, flattened, skipped = [], [], []
    emitted = set()
    # Explicit outer positions win even when an earlier card contains the same ID.
    outer = {mid for mid, (_, parts) in originals.items()
             if not any(p.get('type') == 'forward' for p in parts)}

    def add(ident, outer_id, node_path):
        mid = ident['message_id']
        if mid in emitted or (node_path and mid in outer):
            skipped.append({'outer_message_id': outer_id, 'node_path': node_path,
                            'message_id': mid, 'reason': 'duplicate'})
            return
        emitted.add(mid)
        selected.append(ident)
        if node_path:
            flattened.append({'outer_message_id': outer_id, 'node_path': node_path, 'message_id': mid})

    # Explicit stack preserves depth-first display order without imposing a
    # write-encoder nesting limit on a read-only walk of archived forwards.
    stack = [('original', mid, [], frozenset(), originals[mid]) for mid in reversed(ids)]
    while stack:
        kind, outer_id, path, ancestors, value = stack.pop()
        if kind == 'node':
            meta = identity(value)
            signature = _payload_signature(value.get('message')) if meta else None
            hit = None
            # A packet with a different group/ID/author is not a pointer to an
            # allowed original. Never match by sequence or text alone or probe
            # any other group; the authorized source is checked before lookup.
            if (meta and meta['group_id'] == archive.group and meta['message_id']
                    and value.get('message_type') == 'group' and signature):
                entry = archived.get(meta['message_id']) or await archive.lookup(meta['message_id'])
                if entry:
                    hit = await verified(entry)
            if not hit or hit[0] != meta or _payload_signature(hit[1]) != signature:
                skipped.append({'outer_message_id': outer_id, 'node_path': path, 'reason': 'unverified_origin'})
            else:
                stack.append(('original', outer_id, path, ancestors, hit))
            continue

        if kind == 'segment':
            fid = (value.get('data') or {}).get('id')
            if isinstance(fid, str) and fid in ancestors:
                skipped.append({'outer_message_id': outer_id, 'node_path': path, 'reason': 'forward_cycle'})
                continue
            body = await read('get_forward_msg', {'message_id': fid}) if isinstance(fid, str) and fid else None
            nodes = (body or {}).get('messages')
            if not isinstance(nodes, list) or not nodes:
                skipped.append({'outer_message_id': outer_id, 'node_path': path, 'reason': 'unresolved_forward'})
                continue
            stack.extend(('node', outer_id, [*path, i], ancestors | {fid}, nodes[i])
                         for i in range(len(nodes) - 1, -1, -1))
            continue

        ident, parts = value
        forwards = [p for p in parts if p.get('type') == 'forward']
        if not forwards:
            add(ident, outer_id, path)
        elif len(forwards) != len(parts):
            # The original contains other segments too. It cannot be split
            # through Plan A without reintroducing an unverified nested card.
            skipped.append({'outer_message_id': outer_id, 'node_path': path, 'reason': 'mixed_forward_content'})
        else:
            stack.extend(('segment', outer_id, [*path, i], ancestors, parts[i])
                         for i in range(len(parts) - 1, -1, -1))

    return {'source_group_id': archive.group, 'selected_message_ids': [r['message_id'] for r in selected],
            'flattened': flattened, 'skipped': skipped}, selected


def _response(store, delivery_id, report):
    saved = store.delivery(delivery_id)
    confirmed = next((part['receipt'] for part in saved['receipts'] if part['state'] == 'delivered'), {})
    return {**report, 'status': saved['state'], 'delivery_id': delivery_id,
            'status_url': '/v1/status/' + delivery_id, 'message_id': confirmed.get('message_id')}


async def operation(host, token, name, payload):
    def check():
        bound = caller(host.core, token)
        try:
            host.require_action({'_grant': bound.grant, '_session_id': bound.session_id,
                                 '_turn_id': bound.turn_id}, 'qq.forward')
        except PermissionError:
            raise denied() from None
        return bound

    auth = check()
    target = auth.target
    runtime = host.runtimes.get(target.channel)
    group = str(payload.get('source_group_id', '')) if isinstance(payload, dict) else ''
    if (runtime is None or not group.isascii() or not group.isdecimal() or int(group) < 1
            or not auth.grant.allows('qq.forward', field(target.channel))
            or not auth.grant.allows('qq.forward', field(group))
            or (group != target.channel and not auth.grant.allows('cross_session', field(group)))):
        raise denied()
    try:
        req = OPERATIONS[name].model_validate(payload)
    except ValidationError:
        # Validation details echo input data (including rejected fields).
        raise HTTPException(422, detail={'code': 'forward_invalid_payload'}) from None
    archive = Archive(req.source_group_id)
    if name == 'forward.search':
        try:
            result = await archive.search(req)
        except (sqlite3.Error, ValueError):
            raise HTTPException(503, detail={'code': 'forward_temporarily_unavailable'}) from None
        if check() != auth:
            raise denied()
        return result

    ids = [signed_message_id(mid) for mid in req.message_ids]
    if not all(mid and -(2**31) <= int(mid) < 2**31 for mid in ids) or not req.request_key.strip():
        raise HTTPException(422, detail={'code': 'forward_invalid_payload'})
    # Include the trusted actor in the key domain. Same actor/session/key is
    # replayable across turns; another actor cannot recover its receipt by guessing.
    key = FORWARD_KEY_PREFIX + auth.actor + ':' + req.request_key
    spec = {'source_group_id': str(req.source_group_id), 'message_ids': ids}

    def prior():
        from azimuthd.core.custody.inbox.surface_control import delivery_request
        row = delivery_request(host.core, auth.session_id, key)
        if row is None:
            return None
        saved = json.loads(row['request'] or '{}')
        if (not isinstance(saved, dict) or saved.get('native_quote_spec') != spec
                or json.loads(row['target']) != asdict(target)):
            raise HTTPException(409, detail={'code': 'forward_request_key_conflict'})
        return _response(host.core, row['delivery_id'], saved['native_quote_report'])

    if result := prior():
        return result

    if not runtime.config.napcat_base_url:
        raise HTTPException(503, detail={'code': 'forward_temporarily_unavailable'})
    transport = SimpleNamespace(qq=runtime.gateway, napcat_base_url=runtime.config.napcat_base_url)

    async def read(action, params):
        return await call(transport, target, action, params, missing_ok=True)

    try:
        report, selected = await plan(archive, read, ids, bot_id=str(runtime.config.bot_qq_id or ''))
    except (sqlite3.Error, httpx.HTTPError, CortexError, ValueError):
        raise HTTPException(503, detail={'code': 'forward_temporarily_unavailable'}) from None

    with host.core.tx():
        # An unauthorized steer can arrive while the archive/backend I/O runs.
        if check() != auth:
            raise denied()
        if result := prior():
            return result
        if not selected:
            return {**report, 'status': 'nothing_to_quote', 'delivery_id': None,
                    'status_url': None, 'message_id': None}
        body = {'target_group_id': target.channel, 'originals': selected}
        part = Part('text', text='[原消息合并转发]', source=FORWARD_PART_PREFIX + json.dumps(body))
        request = {'native_quote_spec': spec, 'native_quote_report': report,
                   'source_turn_id': auth.turn_id, 'source_message_ids': auth.inbound_ids}
        delivery = Egress(host.core).send(auth.session_id, key, target, (part,), request=request, prepared=True)
        return _response(host.core, delivery, report)
