"""Durable, best-effort task reactions, outside the event ACK and task paths."""
import asyncio
import json
import time
from slack_sdk.errors import SlackApiError

EMOJI = {'queued': 'hourglass_flowing_sand', 'running': 'eyes', 'ready': 'eyes',
         'completed': 'white_check_mark', 'failed': 'x', 'interrupted': 'warning', 'unknown': 'warning'}


def install(db):
    db.execute('''create table if not exists task_reactions(
        event_id text primary key, desired text not null,
        active text not null default '[]', synced integer not null default 0,
        retry_at real not null default 0, failures integer not null default 0)''')


def enqueue(db, event_id, status):
    db.execute('''insert into task_reactions(event_id, desired) values(?, ?)
        on conflict(event_id) do update set desired=excluded.desired,
        synced=case when desired=excluded.desired then synced else 0 end,
        retry_at=case when desired=excluded.desired then retry_at else 0 end''',
        (event_id, EMOJI[status]))


class Indicators:
    def __init__(self, web, ledger):
        self.web, self.ledger = web, ledger
        self.retry_at = 0

    async def call(self, method, harmless, **kwargs):
        try:
            response = await asyncio.to_thread(method, **kwargs)
            if not response.get('ok'):
                raise RuntimeError('unconfirmed reaction')
        except SlackApiError as exc:
            if exc.response.get('error') != harmless:
                raise

    async def once(self):
        if time.time() < self.retry_at:
            return False
        db = self.ledger.db
        row = db.execute('''select r.*, t.channel, t.message_ts
            from task_reactions r join tasks t using(event_id)
            where r.synced=0 and r.retry_at<=? and t.message_ts!=''
            order by t.created limit 1''', (time.time(),)).fetchone()
        if row is None:
            return False
        event_id, desired = row['event_id'], row['desired']
        active = set(json.loads(row['active']))
        kwargs = {'channel': row['channel'], 'timestamp': row['message_ts']}
        try:
            # Save intent before I/O so an uncertain add is cleaned up after a crash.
            active.add(desired)
            db.execute('update task_reactions set active=? where event_id=?',
                       (json.dumps(sorted(active)), event_id))
            db.commit()
            await self.call(self.web.reactions_add, 'already_reacted', name=desired, **kwargs)
            for old in sorted(active - {desired}):
                await self.call(self.web.reactions_remove, 'no_reaction', name=old, **kwargs)
                active.remove(old)
                db.execute('update task_reactions set active=? where event_id=?',
                           (json.dumps(sorted(active)), event_id))
                db.commit()
            # The task may have advanced during the HTTP request.
            db.execute('''update task_reactions set synced=(desired=?),
                retry_at=0, failures=0 where event_id=?''', (desired, event_id))
            db.commit()
            self.ledger.audit('reaction.confirmed', {'event_id': event_id, 'emoji': desired})
        except Exception as exc:
            error = exc.response.get('error', 'slack_error') if isinstance(exc, SlackApiError) else type(exc).__name__
            delay = min(300, 2 ** min(row['failures'] + 1, 8))
            if error == 'missing_scope':
                delay = 60
            if isinstance(exc, SlackApiError):
                headers = {k.lower(): v for k, v in (exc.response.headers or {}).items()}
                try:
                    delay = max(delay, float(headers.get('retry-after', 0)))
                except (TypeError, ValueError):
                    pass
            if error in ('ratelimited', 'missing_scope', 'invalid_auth', 'token_revoked'):
                self.retry_at = time.time() + max(delay, 30)
            db.execute('''update task_reactions set retry_at=?, failures=failures+1
                where event_id=?''', (time.time() + delay, event_id))
            db.commit()
            self.ledger.audit('reaction.failed', {'event_id': event_id, 'error': error})
        return True

    async def run(self, stop):
        while not stop.is_set():
            await self.once()
            try:
                await asyncio.wait_for(stop.wait(), 1)
            except asyncio.TimeoutError:
                pass
