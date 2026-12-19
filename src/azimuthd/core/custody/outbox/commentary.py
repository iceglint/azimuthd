"""Project trusted assistant commentary, never tool output or user text."""
from __future__ import annotations

from dataclasses import dataclass
import json
import unicodedata


def _normalized(text):
    return ' '.join(unicodedata.normalize('NFC', text).split())


@dataclass(frozen=True)
class CommentarySource:
    session_id: str
    turn_id: str
    sequence: int
    segment_id: str | None = None

    @property
    def key(self):
        return 'commentary:' + json.dumps(
            [self.session_id, self.turn_id, self.segment_id or self.sequence], separators=(',', ':'))


class CommentaryProjection:
    """Upsert/retract is optional; append-only sinks defer until final coverage.

    Pass only admitted activity events from the host worker. Sink calls use the
    stable source key and must be idempotent across transport retries.
    """
    def __init__(self, session_id, turn_id, sink, *, enabled, present=lambda text: text):
        self.identity = session_id, turn_id
        self.sink = sink
        self.enabled = enabled
        self.present = present
        self._items = {}
        self._visible = set()
        self._sources = {}
        self._closed = False

    async def observe(self, event):
        if self._closed or not self.enabled():
            return
        if ((event.get('session_id'), event.get('turn_id')) != self.identity
                or event.get('kind') != 'commentary' or event.get('final')):
            return
        sequence = event.get('sequence')
        text = event.get('text')
        if type(sequence) is not int or not isinstance(text, str) or not _normalized(text):
            return
        text = self.present(text)
        if not _normalized(text):
            return
        normalized = _normalized(text)
        segment = (event.get('data') or {}).get('segment_id')
        identity = segment if isinstance(segment, str) and segment else sequence
        item = self._items.get(identity)
        if item is not None and item != text:
            return  # A source ID cannot be rebound to different text.
        if item is None and normalized in map(_normalized, self._items.values()):
            return
        self._items[identity] = text
        source = self._sources.setdefault(identity, CommentarySource(
            *self.identity, sequence, identity if isinstance(identity, str) else None))
        if callable(getattr(self.sink, 'retract', None)) and identity not in self._visible:
            await self.sink.upsert(source, text)
            self._visible.add(identity)

    async def finish(self, final_text, *, quiet=False):
        if self._closed:
            return
        final = _normalized(self.present(final_text))
        for sequence, text in self._items.items():
            source = self._sources[sequence]
            covered = quiet or not self.enabled() or (
                _normalized(text) == final if source.segment_id else _normalized(text) in final)
            if covered and sequence in self._visible:
                await self.sink.retract(source)
                self._visible.remove(sequence)
            elif not covered and sequence not in self._visible:
                await self.sink.upsert(source, text)
                self._visible.add(sequence)
        self._closed = True



def for_turn(store, session, turn_id, policy_path, *, policy_platforms=()):
    """Construct a projection only for a declared adapter sink and current policy."""
    from azimuthd.core.edge.ports.contracts import Target
    from azimuthd.core.policy.routes.live_policy import LivePolicy
    from azimuthd.core.authority.grants.managed_identity import issued_origin
    from azimuthd.core.edge.ports.platform_registry import activate

    if not policy_path or session.config.get('observation'):
        return None
    adapter = activate(session.target.platform)
    if not adapter or not adapter.commentary_sink:
        return None
    turn = store.active_turn(session.session_id)
    if not turn or turn['turn_id'] != turn_id:
        return None
    from azimuthd.core.authority.task_authority import grant_for
    grant = grant_for(store, session, turn_id=turn_id)
    if not grant.managed_origin or not grant.allows('reply.commentary'):
        return None
    target = Target(**json.loads(turn['target'])) if turn['target'] else session.target
    from pathlib import Path
    policy = LivePolicy(policy_path, platforms=policy_platforms,
                        receipt_dir=Path(session.config.get('state_dir') or Path(policy_path).parent)/'document-receipts',
                        boundary='commentary', receipt_target=f'{target.platform}:{target.channel}')
    lease = issued_origin(store, session, turn_id)
    if lease is None:
        return None

    def check_commit():
        if issued_origin(store, session, turn_id) != lease:
            raise PermissionError('task_capability_denied')
        policy.require(lease, 'reply.commentary', target=target)
        if not policy.behavior(target).get('commentary_projection', False):
            raise PermissionError('task_capability_denied')

    def enabled():
        try:
            check_commit()
            return True
        except PermissionError:
            return False

    project = adapter.project_commentary
    return CommentaryProjection(session.session_id, turn_id,
                                adapter.commentary_sink(target, check_commit), enabled=enabled,
                                present=(lambda text: project(text, target, session)) if project else (lambda text: text))
