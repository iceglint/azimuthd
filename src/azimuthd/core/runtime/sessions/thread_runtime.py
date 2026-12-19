"""A durable opening identity for each Slack work thread, regardless of ingress."""
from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.runtime.sessions.store import dumps
from dataclasses import asdict
import json


def announce(store, session, *, runtime=None, suffix=''):
    target = session.target
    from azimuthd.core.edge.ports.platform_registry import behavior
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
    from azimuthd.core.policy.models.model_selection import route_backend_label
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
            'SELECT request_key,request,parts FROM deliveries WHERE source_session=? AND target=? AND substr(request_key,1,?)=? ORDER BY rowid DESC LIMIT 1',
            (session.session_id, dumps(asdict(target)), len(prefix), prefix),
        ).fetchone()
        if previous:
            # Retention can drop the entire body. Keep just the heading in the
            # Outbox's existing title field; older rows may still have Parts.
            last_heading = (json.loads(previous['request'] or 'null') or {}).get('title')
            if last_heading is None and (parts := json.loads(previous['parts'])):
                last_heading = parts[0]['text'].split('\n', 1)[0]
            if last_heading == heading:
                return None
        number = int(previous['request_key'][len(prefix):]) + 1 if previous else 1
        return store.submit_output(session.session_id, prefix + str(number), target,
            (Part('text', text=text),), request={'title': heading})
