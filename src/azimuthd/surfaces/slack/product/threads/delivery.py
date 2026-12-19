"""Deliver view outboxes without consuming any native notification queue."""
import asyncio


class ThreadDelivery:
    def __init__(self, ledger, send, refresh=None, *, conversation=None, exclude_workers=False):
        self.ledger, self.send, self.refresh = ledger, send, refresh
        self.conversation, self.exclude_workers = conversation, exclude_workers

    async def once(self):
        db = self.ledger.db
        scope, params = '', []
        if self.conversation is not None:
            scope = ' and v.conversation=?'
            params.append(self.conversation)
        elif self.exclude_workers:
            scope = ''' and not exists(select 1 from execution_workers w
                where w.conversation=v.conversation and w.state not in ('lost','exited'))'''
        row = db.execute('''select o.*,v.channel,v.root_ts,v.event_id,v.conversation,
            v.team,v.source_ts from thread_outbox o join thread_views v using(view_key)
            where o.state='pending' and not exists(
              select 1 from thread_outbox earlier where earlier.view_key=o.view_key
              and earlier.id<o.id and earlier.state!='confirmed')
            ''' + scope + ' order by o.id limit 1', params).fetchone()
        if row is None:
            return False
        task = {'event_id': row['event_id'], 'conversation': row['conversation'],
                'channel': row['channel'],
                'reply_thread': '' if row['kind'] == 'root' else row['root_ts']}
        if row['kind'] != 'root' and not task['reply_thread']:
            raise RuntimeError('thread root is not confirmed')
        claimed = db.execute("update thread_outbox set state='sending' where id=? and state='pending'", (row['id'],)).rowcount
        db.commit()
        if not claimed:
            return False
        try:
            await self.send(task, row['body'], delivery_key=row['delivery_key'])
            receipts = db.execute('''select status,slack_ts from deliveries
                where event_id=? order by part''', (row['delivery_key'],)).fetchall()
            if not receipts or any(r['status'] != 'confirmed' or not r['slack_ts'] for r in receipts):
                raise RuntimeError('view delivery not confirmed')
            if row['kind'] == 'root':
                # Root text is bounded to one message; never attach replies to a
                # continuation of a split message.
                if len(receipts) != 1:
                    raise RuntimeError('thread root unexpectedly split')
                db.execute('update thread_views set root_ts=? where view_key=?',
                           (receipts[0]['slack_ts'], row['view_key']))
            db.execute("update thread_outbox set state='confirmed',error=null where id=?", (row['id'],))
            db.commit()
            self.ledger.audit('thread.delivery_confirmed', {
                'view_key': row['view_key'], 'kind': row['kind'],
                'delivery_key': row['delivery_key'], 'slack_ts': receipts[-1]['slack_ts']})
        except asyncio.CancelledError:
            # Leave 'sending' for startup reconciliation via persisted receipts.
            raise
        except Exception as exc:
            status = db.execute('select status from deliveries where event_id=? and status!=?',
                                (row['delivery_key'], 'confirmed')).fetchone()
            state = 'failed' if status and status['status'] == 'failed' else 'unknown'
            db.execute('update thread_outbox set state=?,error=? where id=?',
                       (state, type(exc).__name__, row['id']))
            db.commit()
            self.ledger.audit('thread.delivery_' + state, {
                'view_key': row['view_key'], 'kind': row['kind'],
                'delivery_key': row['delivery_key'], 'error': type(exc).__name__})
        return True

    async def run(self, stop):
        while not stop.is_set():
            try:
                if self.refresh is not None:
                    await self.refresh()
                await self.once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # A presentation failure cannot terminate the main task scheduler.
                self.ledger.audit('thread.worker_error', {'error': type(exc).__name__})
            try:
                await asyncio.wait_for(stop.wait(), 1)
            except asyncio.TimeoutError:
                pass
