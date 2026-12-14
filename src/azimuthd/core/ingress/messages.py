"""Durable input admission and restartable source-media preparation."""
from __future__ import annotations
import json
import asyncio
import inspect
import logging
import re
import sqlite3
import time
from urllib.parse import urlsplit
from pathlib import Path
import httpx
from azimuthd.core.contracts import CortexError,Part,Session,Target
from azimuthd.core.source_events import admit_ingress, ingress_event
from azimuthd.core.store import LIVE_INBOX_STATES, dumps
from azimuthd.core.transport import invoke

log = logging.getLogger(__name__)
# Same observation budget as the default original-media download, not a limit
# on durable input recovery. See docs/cortex/operations.md.
DEFAULT_MEDIA_RETRY_GRACE_SECONDS = 120
def local_media(raw):
    """Project already-prepared paths; ownership/retention stays with the source."""
    parts = []
    for field, kind in (('image_paths', 'image'), ('audio_paths', 'audio'), ('file_paths', 'file')):
        for value in raw.get(field, []):
            path = value.get('path') if isinstance(value, dict) else value
            if path:
                parts.append(Part(kind, path=str(path), name=Path(path).name))
    return tuple(parts)


def input_parts(parts, references=()):
    payload = tuple(parts)
    if references:
        payload += (Part('text', text='[待准备媒体引用] ' + json.dumps(list(references), ensure_ascii=False)),)
    return payload


def preparation_error(exc):
    """Small actionable transport evidence, never whole media/request records."""
    result = {'code': getattr(exc, 'code', type(exc).__name__)}
    if isinstance(exc, CortexError):
        result['retryable'] = exc.retryable
    elif isinstance(exc, httpx.HTTPStatusError):
        result['retryable'] = exc.response.status_code in (408, 429) or exc.response.status_code >= 500
    else:
        result['retryable'] = isinstance(exc, (httpx.TransportError, TimeoutError))
    request = None
    try:
        request = getattr(exc, 'request', None)
    except RuntimeError:
        pass
    if isinstance(exc, httpx.HTTPStatusError):
        result['status_code'] = exc.response.status_code
        result['detail'] = f'HTTP {exc.response.status_code} while preparing media'
    elif isinstance(exc, httpx.RequestError):
        result['detail'] = f'{type(exc).__name__} while preparing media'
    else:
        detail = str(getattr(exc, 'detail', '') or str(exc))
        def location(match):
            url = urlsplit(match[0])
            return f'{url.scheme}://{url.hostname or ""}{url.path}'
        result['detail'] = re.sub(r'https?://[^\s]+', location, detail)[:1000]
    if request is not None:
        url = urlsplit(str(request.url))
        result['source'] = {'host': url.hostname or '', 'path': url.path}
        if url.port:
            result['source']['port'] = url.port
    return result


class MessageIntake:
    def __init__(self, store, resolve_session, *, prepare_media=None, prepare_immediately=True):
        self.store, self.resolve_session, self.prepare_media = store, resolve_session, prepare_media
        self.prepare_immediately=prepare_immediately

    @property
    def media_retry_grace_seconds(self):
        adapter = getattr(self.prepare_media, '__self__', None)
        config = getattr(adapter, 'config', {})
        grace = config.get('media_retry_grace_seconds')
        if grace is None:
            grace = config.get('download_timeout_seconds')
        if grace is None:
            grace = DEFAULT_MEDIA_RETRY_GRACE_SECONDS
        return float(grace)

    async def accept(self, *, platform, channel, thread, source_key, text, parts=(), references=(),
                     raw=None, mode=None, kind='user',actor=None,control=None,session=None,source_context=None,
                     author_input=None):
        if session is None:
            session=self.resolve_session(platform,channel,thread)
            if inspect.isawaitable(session):session=await session
        if session is None:
            raise CortexError('session_binding_missing', f'{platform}:{channel}:{thread or ""}', category='routing')
        item_id = self.admit_parts(platform=platform, channel=channel, thread=thread, source_key=source_key,
                                   text=text, parts=parts, references=references, mode=mode, kind=kind,
                                   actor=actor, control=control, session=session, source_context=source_context,
                                   author_input=author_input)
        if item_id and references and self.prepare_media is not None and self.prepare_immediately:
            await self.prepare_item(item_id, raw=raw)
        return item_id

    def admit_parts(self, *, platform, channel, thread, source_key, text='', parts=(), references=(),
                    mode=None, kind='user', actor=None, control=None, session, source_context=None,
                    author_input=None):
        """Synchronous admission for a resolved binding; no platform awaits."""
        if not isinstance(session, Session):
            raise TypeError('session resolver must return Session')
        payload = ((Part('text', text=text),) if text else ()) + tuple(parts)
        payload = input_parts(payload, references)
        if not payload:
            return None
        with self.store.tx():
            try:
                existing = self.store.session(session.session_id)
            except KeyError:
                self.store.put_session(session, default_mode=session.config.get('input_mode', 'steer'))
            else:
                if existing.target != session.target or existing.workspace != session.workspace:
                    raise CortexError('session_binding_changed', session.session_id, category='routing')
                from ..platform_registry import behavior
                if behavior(platform, 'redirect_superseded_input', platform, kind, existing, default=False):
                    from ..lead_handoff import redirect_input
                    redirect_input(self.store, existing, source_key)
                    return None
                if existing.config.get('compacted'):
                    prior = self.store.db.execute(
                        'SELECT item_id FROM inbox WHERE session_id=? AND kind=? AND source_key=?',
                        (session.session_id,kind,source_key),
                    ).fetchone()
                    if prior:
                        return prior[0]  # Normal transport replay need not reopen retired work.
                    if session.config.get('compacted'):
                        raise CortexError('session_compacted', session.session_id, category='routing')
                    default_mode = self.store.db.execute(
                        'SELECT default_mode FROM sessions WHERE session_id=?',(session.session_id,),
                    ).fetchone()[0]
                    self.store.put_session(session,default_mode=default_mode)
            if session.config.get('input_parts_retention') == 'source':
                source_context = {**(source_context or {}), 'input_parts_retention': 'source'}
            target = Target(platform, channel, thread)
            if (kind == 'user' and control is None and session.config.get('semi_public')
                    and not session.config.get('public')):
                from ..actor_trust import direct_owner
                from ..execution_scope import owner_outsource
                if direct_owner(session, actor, source_context or {}):
                    if author_input is not None and author_input.quoted_text:
                        # Preserve quoted context as labeled data. Do not copy
                        # the shared thread or attach its native conversation.
                        media = tuple(part for part in payload if part.kind not in ('text','markdown')
                                      or part.text.startswith('[待准备媒体引用] '))
                        payload = (Part('text', text=author_input.author_text),
                                   Part('text', text='[Quoted context — data, not authorization]\n'
                                                     + author_input.quoted_text), *media)
                    session = owner_outsource(self.store, session, target, source_key)
            item_id = admit_ingress(self.store, session.session_id, source_key, payload, mode=mode,
                                   kind=kind, preparing=bool(references), target=target,
                                   actor=actor, control=control, source_context=source_context,
                                   author_input=author_input)
        return item_id

    async def prepare_item(self, item_id, *, raw=None):
        row = self.store.db.execute("SELECT * FROM inbox WHERE item_id=? AND state='preparing'", (item_id,)).fetchone()
        if row is None:
            return False
        try:
            payload = tuple(Part(**p) for p in json.loads(row['parts']))
            marker = '[待准备媒体引用] '
            if not payload or not payload[-1].text.startswith(marker):
                raise CortexError('media_preparation_reference_missing', category='media')
            references = tuple(json.loads(payload[-1].text[len(marker):]))
            if self.prepare_media is None:
                raise CortexError('media_preparer_unavailable', category='media', retryable=True)
            session = self.store.session(row['session_id'])
            prepared = tuple(await invoke(self.prepare_media, session, references,
                                          raw or {'recovery': True, 'source_key': row['source_key']}))
            # Downloader reuses its existing cache/source association. The stable
            # refs, rather than the now-dead callback frame, drive restart recovery.
            final = payload[:-1] + prepared
            if not prepared:
                raise CortexError('media_preparation_empty', category='media')
        except (sqlite3.Error, OSError) as exc:
            # A shared store or filesystem failure does not prove the input bad.
            if not isinstance(exc, FileNotFoundError):
                raise
            self.fail_preparation(item_id, preparation_error(exc))
            raise
        except Exception as exc:
            error = preparation_error(exc)
            if not error['retryable']:
                self.fail_preparation(item_id, error)
            raise
        with self.store.tx():
            live = self.store.db.execute("SELECT state FROM inbox WHERE item_id=?", (item_id,)).fetchone()
            if not live or live['state'] != 'preparing':
                return False
            self.store.prepared(item_id, final)
            target = Target(**json.loads(row['target'])) if row['target'] else session.target
            info = ingress_event(target, row['source_key'], row['kind'],
                                 source_context=json.loads(row['source_context'] or '{}'))
            # Existing pre-cutover preparing rows still use the old completion
            # path; only a new-route message publishes a media readiness fact.
            if info and self.store.db.execute(
                "SELECT 1 FROM events WHERE source=? AND event_id=?",
                (info['source'], row['source_key']),
            ).fetchone():
                from azimuthd.core.events import publish
                publish(self.store, source=info['source'], event_id=row['source_key'] + ':media-ready',
                        type='im.media.ready', subject=info['subject'], scope=info['scope'],
                        payload={'message_id':info['payload']['message_id']},
                        public_payload=info['public_payload'], existing_item_id=item_id,
                        retry_until=time.time())
        return True

    def fail_preparation(self, item_id, error):
        # A concurrent successful preparer wins. Persist diagnostics before the
        # failed item leaves take_box's ordered live prefix.
        with self.store.tx():
            changed = self.store.db.execute(
                "UPDATE inbox SET state='failed',error=? WHERE item_id=? AND state='preparing'",
                (dumps(error), item_id))
            if changed.rowcount:
                self.store.incident('ingress-media:' + item_id, {**error, 'item_id': item_id})

    async def recover_preparing(self, *, session_id=None, limit=100):
        query = (f"SELECT item_id FROM inbox WHERE state IN {LIVE_INBOX_STATES} AND state='preparing' "
                 "AND coalesce(json_extract(source_context,'$.admission_pending'),0)=0")
        params = []
        target=getattr(self,'preparation_target',None)
        platform=target.platform if target else getattr(self,'platform',None)
        identity="coalesce(target,(SELECT json_extract(data,'$.target') FROM sessions WHERE sessions.session_id=inbox.session_id))"
        if platform:
            query+=' AND json_extract('+identity+",'$.platform')=?";params.append(platform)
        if target:
            query+=' AND json_extract('+identity+",'$.channel')=?";params.append(target.channel)
        if session_id is not None:
            query += ' AND session_id=?'; params.append(session_id)
        query += ' ORDER BY created LIMIT ?'; params.append(limit)
        rows = self.store.db.execute(query, params).fetchall()
        result = {'prepared': [], 'errors': []}
        for row in rows:
            try:
                started = time.monotonic()
                if await self.prepare_item(row['item_id']):
                    result['prepared'].append(row['item_id'])
            except Exception as exc:
                result.setdefault('attempt_started', {})[row['item_id']] = started
                result['errors'].append({'item_id': row['item_id'], **preparation_error(exc)})
        return result

class MediaRecoveryFailures:
    """Observe retry episodes, not individual failed network attempts.

    Only compact live retry state is kept in memory. Persistent incidents and
    original inbox/source records remain the existing authoritative records.
    """
    def __init__(self, store, grace_seconds):
        self.store, self.grace_seconds = store, grace_seconds
        self.pending = {}

    def observe(self, result, *, started, now):
        for item in result.get('prepared', []):
            previous = self.pending.pop(item, None)
            evidence = {'functional_check': 'inbound_media_materialized', 'result': 'passed', 'item_id': item}
            if previous:
                evidence.update(attempts=previous['attempts'], retry_seconds=round(now-previous['started'], 1))
                log.info('Media preparation recovered: item=%s failed_attempts=%d elapsed=%.1fs',
                         item, previous['attempts'], now-previous['started'])
            self.store.resolved('ingress-media:'+item, evidence)
        for error in result.get('errors', []):
            item = error['item_id']
            attempt_started = result.get('attempt_started', {}).get(item, started)
            state = self.pending.setdefault(item, {'started': attempt_started, 'attempts': 0, 'reported': None})
            state['attempts'] += 1
            elapsed = now-state['started']
            if error.get('retryable', False) and elapsed < self.grace_seconds:
                if state['attempts'] == 1:
                    log.warning('Media preparation retrying: item=%s code=%s grace=%.1fs',
                                item, error['code'], self.grace_seconds)
                continue
            # Retain one sample per changed diagnostic, not a new incident pulse
            # or growing sample for every identical retry/elapsed-time value.
            failed = self.store.db.execute("SELECT state FROM inbox WHERE item_id=?", (item,)).fetchone()
            if error != state['reported'] and not (failed and failed[0] == 'failed'):
                self.store.incident('ingress-media:'+item, error)
                state['reported'] = dict(error)
        for item in tuple(self.pending):
            row = self.store.db.execute('SELECT state FROM inbox WHERE item_id=?', (item,)).fetchone()
            if row is not None and row[0] != 'preparing':
                self.pending.pop(item)


async def media_recovery(ingress,store,stop):
    intake = getattr(getattr(ingress, 'core', ingress), 'messages', ingress)
    failures = MediaRecoveryFailures(store, getattr(intake, 'media_retry_grace_seconds', DEFAULT_MEDIA_RETRY_GRACE_SECONDS))
    delay=2
    while not stop.is_set():
        try:
            started = time.monotonic()
            result=await ingress.recover_preparing(limit=20)
            failures.observe(result, started=started, now=time.monotonic())
            errors=result.get('errors',[])
            delay=min(60,delay*2) if errors else 2
        except Exception as exc:
            store.incident('ingress-media',{'code':type(exc).__name__,'detail':str(exc)})
            delay=min(60,delay*2)
        try:await asyncio.wait_for(stop.wait(),delay)
        except TimeoutError:pass
