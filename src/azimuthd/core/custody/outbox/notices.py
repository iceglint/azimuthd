"""Core-owned notice facts and optional human projections."""
from dataclasses import asdict, dataclass
import time

from azimuthd.core.edge.ports.contracts import Part, Target
from azimuthd.core.runtime.sessions.store import dumps


@dataclass(frozen=True)
class Notice:
    kind: str
    code: str
    turn_id: str | None
    target: Target
    internal_detail: dict


@dataclass(frozen=True)
class NoticeRecord:
    notice_id: str
    projection: str
    delivery_id: str | None


def notice_projection(session, *, default, policy=None, target=None):
    configured = policy.behavior(target or session.target).get('notice_projection') if policy else None
    result = configured or session.config.get('notice_projection') or default
    if result not in {'local_only', 'user_summary'}:
        raise ValueError('invalid notice projection')
    return result


def fault_is_local_only(store, session, row):
    if session.config.get('notice_projection') == 'local_only':
        return True
    turn = row.get('turn_id')
    if not turn:
        return False
    return bool(store.db.execute(
        "SELECT 1 FROM notices WHERE session_id=? AND notice_id IN (?,?) AND projection='local_only'",
        (session.session_id, 'turn-error:' + turn, 'worker-lost:' + turn)).fetchone())


def project_notice(store, notice, *, source_session, key, projection, summary=None):
    from azimuthd.core.custody.outbox.service import Egress

    if projection not in {'local_only', 'user_summary'}:
        raise ValueError('invalid notice projection')
    if not summary:
        projection = 'local_only'
    with store.tx():
        prior = store.db.execute('SELECT projection,delivery_id FROM notices WHERE session_id=? AND notice_id=?',
                                 (source_session, key)).fetchone()
        if prior:
            return NoticeRecord(key, prior['projection'], prior['delivery_id'])
        delivery = Egress(store).send(
            source_session, key, notice.target, (Part('text', text=summary),)
        ) if projection == 'user_summary' else None
        store.db.execute('INSERT INTO notices VALUES(?,?,?,?,?,?)',
                         (source_session, key, dumps(asdict(notice)), projection, delivery, time.time()))
        return NoticeRecord(key, projection, delivery)
