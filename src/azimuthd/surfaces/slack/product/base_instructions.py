"""Read the configured base and preserve native history across base changes."""
import hashlib
import json
from pathlib import Path
from azimuthd.core.cognition.projection.instruction_sources import configured_source, configured_base


def signature(text):
    return hashlib.sha256(text.strip().encode('utf-8')).hexdigest()






def recorded_signature(thread, home):
    path = Path(thread['path']).resolve(strict=True)
    path.relative_to(Path(home).resolve())
    with path.open() as stream:
        for index, line in enumerate(stream):
            if index >= 20:
                break
            record = json.loads(line)
            if record.get('type') == 'session_meta':
                value = record.get('payload', {}).get('base_instructions')
                if isinstance(value, dict):
                    value = value.get('text')
                if not isinstance(value, str):
                    raise ValueError('native session has no recorded base identity')
                return signature(value)
    raise ValueError('native session metadata was not found')


async def load_thread(model, common, conversation, *, recovery=None):
    common = dict(common)
    base = model.base_instructions
    if base is not None:
        common['baseInstructions'] = base
    row = model.ledger.db.execute('select thread_id from sessions where conversation=?', (conversation,)).fetchone()
    if row:
        tid = row['thread_id']
        if tid not in model.loaded:
            changed = False
            if base is not None and recovery is None:
                read = await model.server.request('thread/read', {'threadId': tid, 'includeTurns': False}, timeout=60)
                changed = recorded_signature(read['thread'], model.cfg['codex_home']) != signature(base)
            if changed:
                forked = await model.server.request('thread/fork', dict(common, threadId=tid), timeout=60)
                new_tid = forked['thread']['id']
                if new_tid == tid:
                    raise RuntimeError('base replacement did not create a fresh native thread')
                model.ledger.db.execute('update sessions set thread_id=? where conversation=?', (new_tid, conversation))
                model.ledger.db.commit()
                model.ledger.audit('thread.base_replaced', {'conversation': conversation, 'previous_thread': tid,
                    'thread_id': new_tid, 'effective_base_sha256': signature(base), 'history_preserved': True})
                tid = new_tid
            else:
                await model.server.request('thread/resume', dict(common, threadId=tid), timeout=60)
    else:
        started = await model.server.request('thread/start', common, timeout=60)
        tid = started['thread']['id']
        model.ledger.db.execute('insert into sessions values(?,?)', (conversation, tid))
        model.ledger.db.commit()
    model.loaded.add(tid)
    return tid
