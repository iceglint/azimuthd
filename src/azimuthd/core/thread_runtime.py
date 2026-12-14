"""A durable opening identity for each Slack work thread, regardless of ingress."""
from azimuthd.core.egress import Egress
from .contracts import Part
from .store import dumps
from dataclasses import asdict
import json


def announce(store, session, *, runtime=None, suffix=''):
    target = session.target
    from .platform_registry import behavior
    if not behavior(target.platform, 'thread_announcement', session, default=False):
        return None
    runtime = runtime or {}
    backend = runtime.get('harness') or session.harness
    cfg = session.config
    route = cfg.get('harnesses', {}).get(backend, {})
    route = route if isinstance(route, dict) else {}
    provider = (runtime['provider'] if 'provider' in runtime
                else route.get('provider') or (cfg.get('provider') if backend == session.harness else None))
    model = runtime.get('model') or route.get('model') or (cfg.get('model') if backend == session.harness else None)
    effort = runtime.get('effort') or route.get('effort') or (cfg.get('effort') if backend == session.harness else None)
    from .model_selection import route_backend_label
    backend_label = route_backend_label({'backend': backend, 'provider': provider})
    text = f'Harness：{backend_label} · 模型：{model or "原生默认（启动后确认）"}'
    if effort:
        text += f' · 推理强度：{effort}'
    heading = text
    if suffix:
        text += '\n' + suffix
    prefix = 'thread-runtime:' + str(target.thread) + ':'
    with store.tx():
        previous = store.db.execute(
            'SELECT request_key,parts FROM deliveries WHERE source_session=? AND target=? AND substr(request_key,1,?)=? ORDER BY rowid DESC LIMIT 1',
            (session.session_id, dumps(asdict(target)), len(prefix), prefix),
        ).fetchone()
        # Outbox already retains the delivered semantic Part after transport
        # cleanup. Reuse it instead of retaining a second identity record.
        if previous and json.loads(previous['parts'])[0]['text'].split('\n', 1)[0] == heading:
            return None
        number = int(previous['request_key'][len(prefix):]) + 1 if previous else 1
        return Egress(store).send(session.session_id, prefix + str(number), target,
            (Part('text', text=text),))
