"""One background owner of durable Outbox jobs, shared by every message type."""
from __future__ import annotations

from azimuthd.core.edge.ports.managed_transport import has_native_receipt

import asyncio
from contextlib import contextmanager, nullcontext
import fcntl
import json
from pathlib import Path
from dataclasses import asdict,replace
import time
from azimuthd.core.runtime.sessions.store import dumps, sqlite_busy, without_busy_wait

from azimuthd.core.edge.ports.contracts import CortexError, Part, ReadbackPending, Target, part_media_paths
from azimuthd.core.edge.ports.transport import PREWRITE_ERROR_CODES
from azimuthd.core.authority.grants.files.media_transport import MediaBoundary, media_boundary, source_size
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.exposure.delivery_text import display_target_allowed
from azimuthd.core.edge.ports.media_errors import FileError
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.custody.outbox.service import check_c2c_destination, outbound_grant, require_message_capability
from azimuthd.core.custody.outbox import retired_route
from azimuthd.core.edge.ports.platform_registry import activate, behavior, supports
from azimuthd.core.runtime.sessions.ledger_retry import LedgerWrites, retry_sqlite_write
from azimuthd.core.edge.ports.native_progress import NativeWriteRejected, ResumeDelivery

# Several backoff cycles for eventual consistency, below the 900s production
# backlog alarm. This is not a TTL on queued work or known-safe write retries.
UNCERTAIN_RETRY_WINDOW = 300


class _HideC2C(Exception):
    """The current audience vetoed a new write, not an uncertain write."""


def _direct_service_display(store, source, request):
    """Only a signed producer obligation, never a service-originated child turn."""
    from azimuthd.core.authority.task_authority import outgoing_task
    from azimuthd.core.storage.turn_grants import ceiling

    service = source.config.get('caller_service')
    if not service or source.session_id != f'companion:{service}' or request.get('source_turn_id'):
        return False
    task = outgoing_task(store, source.session_id, request)
    return (task is not None and task.origin_actor == f'service:{service}'
            and ceiling(store, task) is not None)


class Delivery:
    def __init__(self, store, providers, *, incident_sink=None, max_attempts=20, session_bindings=None,
                 renderer_url=None, state_dir=None, live_policy=None, bound_actions=None, assets=None):
        self.store, self.providers = store, providers
        self.incident_sink = incident_sink
        limits = max_attempts.values() if isinstance(max_attempts, dict) else (max_attempts,)
        if any(type(limit) is not int or limit < 1 for limit in limits):
            raise ValueError('outbox_max_attempts must be a positive integer or a map of platform limits')
        self.max_attempts = max_attempts
        self.session_bindings = session_bindings
        self.renderer_url = renderer_url
        self.state_dir = state_dir
        from azimuthd.core.authority.assets import AssetService
        self.assets = assets if assets is not None else AssetService()
        self.live_policy = live_policy
        self.bound_actions = dict(bound_actions or {})
        self.wake = asyncio.Event()
        self.stop = asyncio.Event()
        self._pending_checkpoints = LedgerWrites(store)
    async def run(self):
        with self.owner():
            recover = True
            while not self.stop.is_set():
                try:
                    if recover:
                        with without_busy_wait(self.store.db):
                            self.store.recover_deliveries()
                        recover = False
                    if await self.once():
                        continue
                except Exception as exc:
                    if not sqlite_busy(exc):
                        raise
                    recover = True
                    await asyncio.sleep(.25)
                    continue
                self.wake.clear()
                try:
                    await asyncio.wait_for(self.wake.wait(), timeout=.5)
                except TimeoutError:
                    pass

    async def once(self):
        """Claim, validate, prepare, resume native parts, then settle one delivery.

        The attempt owns its receipt/uncertainty state through the failure exit.
        C2C additionally admits the bound Inbox item before Outbox settlement.
        """
        from azimuthd.core.runtime.sessions.lead_state import LeadRouteBusy

        self._pending_checkpoints.flush()
        with without_busy_wait(self.store.db):
            delivery = self.store.claim_delivery()
        if delivery is None:
            return False
        delivery_id = delivery['delivery_id']
        target = Target(**delivery['target'])
        provider = self.providers.get(target.platform)
        planned=();original=();plan_committed=False;session=None;writing=False
        ordinal=None;operation='prepare'; boundary_token=None; write_guard=None
        acknowledged = False
        validated_target = None

        try:
            # Resolve and revalidate the bound target before presentation or transport.
            request=json.loads(delivery['request']) if delivery.get('request') else None
            validate = getattr(provider, 'validate_target', None)
            if validate and any(row['receipt'] for row in delivery['receipts']):
                # Reconcile existing native writes before resolving a possibly
                # missing legacy Core binding. Preserve their uncertainty.
                await validate(target, receipts=[row['receipt'] for row in delivery['receipts']])
                validated_target = target
            if (delivery['mode'] == 'c2c' and supports(target.platform, 'pin_c2c_thread') and
                    not (isinstance(request, dict) and request.get('destination') == 'new_thread') and
                    not delivery['target_item']):
                from azimuthd.core.runtime.sessions.lead_state import pin_delivery
                with self.store.tx():
                    delivery = pin_delivery(self.store, delivery, target, self._c2c_target_session(delivery, target))
                    target = Target(**delivery['target'])
            if provider is None:
                raise CortexError('provider_unavailable', target.platform, category='configuration')
            canonical = self.normalize_target(target)
            if canonical != target:
                # Repair accepted legacy routes through the normal Outbox owner,
                # retaining operation identity, receipts and source provenance.
                self.store.db.execute('UPDATE deliveries SET target=?,version=version+1 WHERE delivery_id=?',
                                      (dumps(asdict(canonical)), delivery_id))
                delivery = self.store.delivery(delivery_id)
                target = canonical
            request=json.loads(delivery['request']) if delivery.get('request') else None
            opening=(isinstance(request,dict) and request.get('destination')=='new_thread'
                     and not request.get('thread_bound'))
            validate=getattr(provider,'validate_target',None)
            if validate and target != validated_target:
                # Native address checks belong to the IM adapter, before any
                # provenance/body/file write. A new thread starts with a root
                # channel message; its confirmed receipt supplies the address.
                await validate(replace(target,thread=None) if opening else target,
                               receipts=tuple(row['receipt'] for row in delivery['receipts']))
            request = json.loads(delivery['request']) if delivery.get('request') else None
            source_session = self.store.session(delivery['source_session'])
            event_guard = request.get('event_display') if isinstance(request, dict) else None
            if event_guard and not delivery['prepared'] and not self.store.permits_event_display(
                    event_guard, target, source_session.session_id):
                raise CortexError('event_display_authority_changed', category='routing')
            # Inspect durable transport receipts without needing a fresh grant.
            # A resumed write still has to pass the same checks as a first send.
            grant = None if delivery['prepared'] else outbound_grant(self.store, source_session, request)
            field = field_key(target)
            original = tuple(Part(**p) for p in delivery['parts'])
            if grant is not None and delivery['mode'] == 'display':
                require_message_capability(grant, target, 'display', delivery['request_key'], request, original)
            attachment = any(part_media_paths(part) for part in original if part.kind != 'diff')
            boundary = None
            if attachment and grant is not None:
                boundary = self.media_boundary(source_session, grant, field, request)
                boundary_token = media_boundary.set(boundary)
            new_thread_req = isinstance(request, dict) and request.get('destination') == 'new_thread'
            c2c_target = self._c2c_target_session(delivery, target) if delivery['mode'] == 'c2c' and not opening else None
            c2c_probe = c2c_target
            if delivery['mode'] == 'c2c' and c2c_probe is None and isinstance(request, dict):
                binding_ref = request.get('channel_binding')
                if isinstance(binding_ref, dict) and isinstance(binding_ref.get('target'), dict) and self.session_bindings:
                    c2c_probe = self.session_bindings.template(Target(**binding_ref['target']))
                elif request.get('template_session'):
                    try:
                        c2c_probe = self.store.session(request['template_session'])
                    except KeyError:
                        c2c_probe = None
            inbox_only = False
            if delivery['mode'] == 'c2c' and not delivery['target_item']:
                if c2c_probe is None or field_key(c2c_probe.target) != field:
                    raise CortexError('c2c_target_binding_mismatch', category='authorization')
                if not delivery['prepared']:
                    _, inbox_only = self._check_thread_sandbox(
                        delivery, request, c2c_probe, custody_only=retired_route.inactive(self.store, request, target))
            timer_opening = opening and request.get('system_notice') == 'wakeup_timer'
            if timer_opening:
                if (c2c_probe is None or configured_field_access(c2c_probe.config) == 'public'
                        or behavior(target.platform, 'new_thread_error', c2c_probe)):
                    raise CortexError('timer_target_binding_changed', category='routing')
                if root := request.get('same_workspace_root'):
                    if (str(Path(c2c_probe.workspace).resolve()) != root
                            or str(Path(self.store.session(request['origin_wakeup']['origin_session']).workspace).resolve()) != root):
                        raise CortexError('timer_target_binding_changed', category='routing')
                if not self.store.db.execute(
                        'SELECT 1 FROM wakeup_origins WHERE delivery_id=?', (delivery_id,)).fetchone():
                    content = None
                    if brief := request.get('brief_path'):
                        from azimuthd.core.authority.identity.thread_brief import capture_thread_brief
                        source_root, target_root = request['brief_workspaces']
                        if str(Path(c2c_probe.workspace).resolve()) != target_root:
                            raise CortexError('timer_target_binding_changed', category='routing')
                        try:
                            content = capture_thread_brief(brief, source_root, target_root)
                        except ValueError as exc:
                            raise CortexError(str(exc), category='routing') from exc
                    with self.store.tx():
                        self.store.db.execute('INSERT OR IGNORE INTO wakeup_origins(delivery_id,brief) VALUES(?,?)',
                                              (delivery_id, content))
            # Project the recipient's presentation and persist the transport plan.
            hide_c2c_push = inbox_only or (delivery['mode'] == 'c2c' and
                                           await self._should_hide_c2c_push(delivery, target, provider, c2c_probe))
            surface = activate(target.platform)
            if not delivery['prepared']:
                session, original, planned = await self._prepare_parts(
                    delivery, request, target, provider, surface, source_session, c2c_probe,
                    new_thread_req, timer_opening, hide_c2c_push, grant,
                )
                from azimuthd.core.custody.outbox.transport_retention import generated_paths
                derived=set(generated_paths(original,planned,session.config.get('artifact_dir')))
                if boundary is not None and derived:
                    media_boundary.set(replace(boundary, derived=tuple(map(str, derived))))
                with self.store.tx():
                    from azimuthd.core.runtime.sessions.transfers import reserve_delivery
                    sizes=reserve_delivery(self.store,session,delivery,planned)
                    self.store.db.execute('UPDATE deliveries SET parts=?,prepared=1,version=version+1 WHERE delivery_id=?',
                                          (dumps([asdict(p) for p in original]), delivery_id))
                    self.store.db.execute('DELETE FROM delivery_parts WHERE delivery_id=?',(delivery_id,))
                    self.store.db.executemany("INSERT INTO delivery_parts(delivery_id,ordinal,state,transport_payload,derived_paths,receipt) VALUES(?,?,'pending',?,?,?)",
                        [(delivery_id,i,dumps(asdict(part)),dumps([mp for mp in part_media_paths(part) if Path(mp).resolve() in derived]),dumps({'transfer_bytes':sizes[i]} if sizes[i] else {})) for i,part in enumerate(planned)])
                    from azimuthd.core.custody.outbox.transport_retention import track_generated
                    track_generated(self.store,delivery_id,original,planned,session.config.get('artifact_dir'))
                plan_committed=True
                delivery=self.store.delivery(delivery_id)

            # Resume from durable per-part checkpoints; keep the in-flight write
            # guard in the same scope as failure and reconciliation handling.
            for saved in delivery['receipts']:
                i=saved['ordinal']
                request=json.loads(delivery['request']) if delivery.get('request') else None
                new_thread=isinstance(request,dict) and request.get('destination')=='new_thread'
                target=(replace(Target(**delivery['target']),thread=None) if new_thread and i==0 else Target(**delivery['target']))
                if saved['state'] == 'delivered':
                    if new_thread and i==0:
                        bound_target = (self._synthetic_c2c_target(target, delivery_id)
                                        if saved['receipt'].get('hidden') else provider.conversation_target(target,saved['receipt']))
                        delivery=self._bind_conversation(delivery,bound_target)
                    continue
                raw=json.loads(saved['transport_payload']) if saved.get('transport_payload') else delivery['parts'][i]
                part = Part(**raw)
                if boundary is not None:
                    media_boundary.set(replace(boundary, derived=tuple(json.loads(saved.get('derived_paths') or '[]'))))
                ordinal=i
                writing=False
                write_guard=None
                previous = delivery.get('error') or {}
                previous = previous if previous.get('ordinal') == ordinal else {}
                deadline = previous.get('uncertain_deadline')
                key = f'{delivery_id}:{i}'
                receipt = saved['receipt']
                if isinstance(request, dict) and (request.get('input_transfer_receipt')
                                                  or request.get('input_transfer_private_jump')):
                    receipt = {**receipt, 'no_unfurl': True}
                fork_root = i == 0 and behavior(target.platform, 'fork_root_readback', request, default=False)
                if fork_root:
                    receipt = {**receipt, 'reconcile_only_after_post':True}
                if i==0 and isinstance(request,dict) and request.get('replace_message_id'):
                    receipt={**receipt,'replace_message_id':request['replace_message_id']}
                if (i == 0 and isinstance(request, dict) and request.get('reply_to_message_id')
                        and 'reply_to_message_id' not in receipt
                        and not (request.get('implicit_reply_to') and surface and surface.is_markdown_image
                                 and surface.is_markdown_image(part))):
                    receipt = {'reply_to_message_id': str(request['reply_to_message_id']), **receipt}
                elif i > 0 and new_thread and delivery.get('mode') == 'display' and supports(target.platform, 'reply_anchor') and target.thread and 'reply_to_message_id' not in receipt:
                    receipt = {'reply_to_message_id': str(target.thread), **receipt}
                acknowledged = bool(receipt.get('messages') or has_native_receipt(receipt))

                def checkpoint(value, ordinal=i):
                    nonlocal acknowledged
                    self._checkpoint(delivery_id, ordinal, value)
                    acknowledged |= bool(value.get('messages') or has_native_receipt(value))

                known_unwritten = (previous.get('definite_prewrite_failure') is True
                                   and not previous.get('readback_only') and not acknowledged)
                # On first send no readback is necessary; on recovery check first.
                confirmed = None
                if not known_unwritten and (saved['receipt'] or delivery['attempts'] > 1):
                    operation='inspect'
                    if deadline is None:
                        confirmed = await provider.inspect(target, part, key, receipt)
                    else:
                        # Manual retry of an expired job may gather read-only
                        # evidence, but cannot re-open its native write window.
                        remaining = deadline - time.time()
                        async with asyncio.timeout(remaining if remaining > 0 else 5):
                            confirmed = await provider.inspect(target, part, key, receipt)
                resumable = isinstance(confirmed, ResumeDelivery)
                if resumable:
                    if deadline is not None and deadline <= time.time():
                        raise ReadbackPending(previous.get('readback_only') or 'native_write_outcome_unknown')
                    # Provider has resolved the previous native write boundary.
                    # Keep the original diagnostic, not its read-only window.
                    reconciled_unknown = bool(previous.get('uncertain') or previous.get('readback_only')
                                              or previous.get('uncertain_deadline') is not None)
                    previous = {k: v for k, v in previous.items()
                                if k not in {'readback_only', 'uncertain_deadline', 'uncertain'}}
                    if reconciled_unknown:
                        previous['prior_unknown_write'] = True
                    if (delivery.get('error') or {}).get('ordinal') == ordinal:
                        delivery['error'] = previous
                    deadline = None
                    receipt = confirmed.receipt
                    confirmed = None
                    checkpoint(receipt)
                if not confirmed:
                    if previous.get('readback_only'):
                        raise ReadbackPending(previous['readback_only'])
                    if deadline is not None and deadline <= time.time():
                        raise CortexError('delivery_reconciliation_expired', category='delivery', uncertain=True)
                    if (fork_root and receipt.get('stage') == 'message'
                            and not (known_unwritten or resumable or receipt.get('fork_post_rejected'))):
                        raise ReadbackPending('fork_root_awaiting_readback')
                    if isinstance(request, dict) and (item_id := request.get('input_transfer_root')):
                        from azimuthd.core.runtime.sessions.input_transfer import root_still_needed
                        if not root_still_needed(self.store, source_session, item_id, request['source_turn_id']):
                            raise CortexError('input_transfer_source_settled', category='routing')
                    if isinstance(request, dict) and (guard := request.get('input_transfer_receipt')):
                        # Recheck even after readback proves a previous attempt
                        # unwritten. A narrower destination address is private.
                        audiences = guard.get('audiences')
                        if audiences is None:  # Already queued under the equal-audience format.
                            audiences = dict.fromkeys(guard['channels'], guard['members'])
                        for channel, members in audiences.items():
                            lookup = behavior(target.platform, 'input_transfer_audience', provider,
                                              Target(target.platform, channel))
                            if not lookup or await lookup != frozenset(members):
                                raise CortexError('input_transfer_receipt_audience_changed', category='routing')
                    if attachment and boundary is None:
                        grant = outbound_grant(self.store, source_session, request)
                        require_message_capability(grant, target, delivery['mode'], delivery['request_key'],
                                                   request, original)
                        boundary = self.media_boundary(source_session, grant, field, request)
                        boundary_token = media_boundary.set(replace(
                            boundary, derived=tuple(json.loads(saved.get('derived_paths') or '[]'))))
                    if part.kind != 'diff':
                        for media_path in part_media_paths(part):
                            if boundary is not None:
                                try:
                                    source_size(media_path)
                                except FileError as exc:
                                    raise CortexError(exc.code, category='artifact') from exc
                            elif not Path(media_path).is_file():
                                raise CortexError('source_missing', media_path, category='artifact')
                    authority = request.get('action_authority') if isinstance(request, dict) else None
                    bound_display = (delivery['mode'] == 'display' and isinstance(request, dict)
                                     and request.get('task_authority_id'))
                    task_display = (bound_display and not authority
                                    and (new_thread or 'original_parts' in request or source_session.target != target))

                    def check_source():
                        if event_guard and not self.store.permits_event_display(
                                event_guard, target, source_session.session_id):
                            raise CortexError('event_display_authority_changed', category='routing')
                        if delivery['mode'] == 'c2c':
                            current, hidden = self._check_thread_sandbox(delivery, request, c2c_probe)
                            if hidden:
                                raise _HideC2C
                        elif bound_display or attachment:
                            current = outbound_grant(self.store, source_session, request)
                            require_message_capability(current, target, 'display', delivery['request_key'],
                                                       request, original)
                        else:
                            return
                        if task_display:
                            if request.get('input_transfer_root'):
                                allowed = current.allows('input_transfer', field) and (
                                    source_session.target == target or current.allows('cross_session', field))
                            else:
                                allowed = display_target_allowed(
                                    current, self.normalize_target(source_session.target), self.normalize_target(target),
                                    service=_direct_service_display(self.store, source_session, request),
                                    new_thread=new_thread)
                            if not allowed:
                                raise CortexError('delivery_target_outside_scope', category='authorization')
                        if attachment:
                            # A renderer or bundled transport can remove the original
                            # URI. Revocation still applies to those prepared bytes.
                            self.assets.prepare(current, field, original)

                    def begin_write():
                        # Crash/DB contention after this point must not turn a
                        # possibly accepted platform write into a blind replay.
                        nonlocal write_guard
                        guard = {'ordinal': ordinal, 'uncertain': True,
                                 'readback_only': 'native_write_outcome_unknown',
                                 'uncertain_deadline': time.time() + UNCERTAIN_RETRY_WINDOW}
                        recovery = {k: v for k, v in previous.items()
                                    if k not in {'definite_prewrite_failure', 'definite_zero_external_effect'}}
                        self.store.db.execute('UPDATE deliveries SET error=? WHERE delivery_id=?',
                                              (dumps({**recovery, **guard}), delivery_id))
                        write_guard = guard
                    try:
                        if hide_c2c_push or (delivery['mode'] == 'c2c' and
                                await self._should_hide_c2c_push(delivery, target, provider, c2c_probe)):
                            raise _HideC2C
                        if authority or ((event_guard or bound_display or attachment or delivery['mode'] == 'c2c') and hasattr(provider, 'send_managed')):
                            from azimuthd.core.policy.routes.live_policy import OriginLease
                            origin = OriginLease(**authority['origin']) if authority else None

                            def check_commit():
                                if delivery['mode'] == 'c2c' and self._c2c_push_policy(delivery, target, c2c_probe):
                                    raise _HideC2C
                                try:
                                    check_source()
                                except (PermissionError, FileError) as exc:
                                    # This checkpoint explicitly rejected the next
                                    # write; earlier accepted prefixes stay recorded.
                                    raise CortexError(getattr(exc, 'code', str(exc)), category='authorization') from exc
                                if not authority:
                                    return
                                try:
                                    if self.live_policy is None:
                                        raise PermissionError('task_policy_unavailable')
                                    snapshot = authority.get('binding')
                                    if snapshot is not None:
                                        from azimuthd.core.authority.grants.managed_actions import check_action_files
                                        action = self.bound_actions.get(snapshot['binding_id'])
                                        if (action is None or action.encode() != snapshot or action.target != target
                                                or asdict(action.source_target) != delivery['source_target']):
                                            raise PermissionError('task_capability_denied')
                                        originals = tuple(Part(**p) for p in request['original_parts'])
                                        if any(p.kind not in action.allowed_parts for p in originals):
                                            raise PermissionError('task_capability_denied')
                                        check_action_files(source_session, originals)
                                        with self.live_policy.commit(origin, authority['capability'],
                                                                     target=action.source_target):
                                            self.live_policy._require(origin, action.capability, target=action.source_target)
                                    else:
                                        self.live_policy.require(origin, authority['capability'], target=target)
                                except PermissionError as exc:
                                    raise CortexError(str(exc), category='authorization',
                                                      retryable=str(exc) == 'task_policy_unavailable') from None

                            if not hasattr(provider, 'send_managed'):
                                raise CortexError('managed_transport_unavailable', category='authorization')
                            check_commit()
                            begin_write()
                            writing = True
                            operation = 'send'
                            receipt = await provider.send_managed(target, part, key, receipt, checkpoint, check_commit)
                        else:
                            # A provider visibility probe may itself have yielded.
                            if delivery['mode'] == 'c2c' and self._c2c_push_policy(delivery, target, c2c_probe):
                                raise _HideC2C
                            check_source()
                            begin_write()
                            writing = True
                            operation = 'send'
                            receipt = await provider.send(target, part, key, receipt, checkpoint)
                    except _HideC2C:
                        hide_c2c_push = True
                        # Inspect has already resolved any uncertain earlier write.
                        # Keep confirmed prefixes, including a posted Slack root.
                        native = self.store.delivery(delivery_id)['receipts'][i]['receipt']
                        posted = bool(native.get('messages') or has_native_receipt(native))
                        synthetic = new_thread and i == 0 and not posted
                        if synthetic:
                            # No platform root exists to bind on a native-only Surface.
                            writing = False
                            write_guard = None
                            bound_target = self._synthetic_c2c_target(target, delivery_id)
                        self._checkpoint(delivery_id, i, {**native, 'confirmed': True,
                                         'hidden': not posted, 'destination': 'target_inbox'}, delivered=True)
                        if synthetic:
                            delivery = self._bind_conversation(delivery, bound_target)
                        elif new_thread and i == 0:
                            delivery = self._bind_conversation(delivery, provider.conversation_target(target, {**native,
                                'messages': native.get('messages', [])[:1]}))
                        write_guard = None
                        writing = False
                        if (delivery.get('error') or {}).get('ordinal') == i:
                            with self.store.tx():
                                self.store.db.execute('UPDATE deliveries SET error=NULL WHERE delivery_id=?',
                                                      (delivery_id,))
                            delivery['error'] = None
                        continue
                    operation = 'checkpoint'
                    checkpoint(receipt)
                    # send() is the platform-write boundary. Providers that
                    # already verified the native receipt return confirmed=True;
                    # repeating that readback can turn a delivered message into
                    # an uncertain retry while history lags, causing duplicates.
                    operation='inspect'
                    confirmed = receipt if receipt.get('confirmed') is True else await provider.inspect(target, part, key, receipt)
                if not confirmed or isinstance(confirmed, ResumeDelivery):
                    raise ReadbackPending('delivery_not_confirmed', 'Platform result has not been confirmed')
                self._checkpoint(delivery_id, i, confirmed, delivered=True)
                write_guard = None
                writing = False
                if (delivery.get('error') or {}).get('ordinal') == i:
                    delivery['error'] = None
                if new_thread and i==0:
                    delivery=self._bind_conversation(delivery,provider.conversation_target(target,confirmed))
            # Bind and admit C2C before confirming delivery; display has no Inbox step.
            target=Target(**delivery['target'])
            if delivery['mode'] == 'c2c':
                self._admit_c2c(delivery, delivery_id, target)
                bound = json.loads(delivery.get('request') or '{}')
                if (isinstance(bound, dict) and bound.get('thread_bound') and not hide_c2c_push
                        and not await self._should_hide_c2c_push(delivery, target, provider, c2c_probe)):
                    # A native opening notice belongs to the visible delivery;
                    # don't queue it after a partially hidden opening.
                    from azimuthd.core.runtime.sessions.thread_runtime import announce
                    announce(self.store, self.store.session(bound['target_session']))
            recovery={'functional_check':'target_inbox_delivery' if hide_c2c_push else 'platform_parts_readback','result':'passed','delivery_id':delivery_id,
                      'receipts':[p['receipt'] for p in self.store.delivery(delivery_id)['receipts']]}
            self.store.set_delivery(delivery_id, 'delivered', recovery=recovery)
            from azimuthd.core.custody.outbox.transport_retention import release_transport
            release_transport(self.store,delivery_id)
            if isinstance(request, dict) and (jump := request.get('input_transfer_private_jump')):
                # The durable public receipt is already settled. The ephemeral
                # companion is best-effort, never replayed or downgraded to a
                # normal post, including on timeout or a lost API response.
                try:
                    offered = behavior(target.platform, 'input_transfer_private_jump', provider, target, jump)
                    if offered:
                        async with asyncio.timeout(5):
                            await offered
                except Exception:
                    pass
            # Error notices confirm only notification delivery. The incident
            # bridge reconciles the failed task's own business result separately.
        except LeadRouteBusy as exc:
            previous = self.store.delivery(delivery_id).get('error') or {}
            if previous.get('readback_only'):
                self.store.set_delivery(delivery_id, 'delivery_unknown', error=previous, delay=2)
            else:
                self.store.set_delivery(delivery_id, 'retrying', error=exc.to_dict(), delay=2)
        except asyncio.CancelledError:
            self.store.recover_deliveries()
            raise
        except Exception as exc:
            if planned and not plan_committed and session:
                from azimuthd.core.custody.outbox.transport_retention import discard_uncommitted
                discard_uncommitted(original,planned,session.config.get('artifact_dir'))
            if sqlite_busy(exc):
                if self._pending_checkpoints.pending:
                    await retry_sqlite_write(self.store, self._pending_checkpoints.flush)
                raise
            await self._settle_failure(
                exc, delivery, delivery_id, target, ordinal, operation, writing,
                write_guard, acknowledged,
            )
        finally:
            if boundary_token is not None:
                media_boundary.reset(boundary_token)
        return True

    async def close(self):
        self.stop.set(); self.wake.set()
        opened = getattr(self.providers, 'opened', self.providers.values)
        for provider in tuple(opened()):
            await provider.close()

    async def _prepare_parts(
        self, delivery, request, target, provider, surface, source_session, c2c_probe,
        new_thread_req, timer_opening, hide_c2c_push, grant,
    ):
        """Produce the platform presentation without committing its transport plan."""
        session=replace(self.store.session(delivery['source_session']),target=target)
        presentation = surface.prepare_delivery(request) if surface and surface.prepare_delivery and isinstance(request, dict) else {}
        root_cfg=getattr(provider,'root_config',None) or {}
        fallback_renderer=self.renderer_url or root_cfg.get('renderer_url')
        if not fallback_renderer and root_cfg.get('onboarding_preset'):
            from azimuthd.core.capabilities.media.rendering.runtime import managed_url
            fallback_renderer = managed_url(root_cfg)
        fallback_state_dir=self.state_dir or root_cfg.get('state_dir')
        if (fallback_renderer and not session.config.get('renderer_url')) or (fallback_state_dir and not session.config.get('artifact_dir')) or presentation.get('session_config'):
            cfg=dict(session.config)
            if fallback_renderer and not cfg.get('renderer_url'):
                cfg['renderer_url']=fallback_renderer
            if fallback_state_dir and not cfg.get('artifact_dir'):
                cfg['artifact_dir']=str(Path(fallback_state_dir)/'artifacts'/session.session_id.replace('/','_'))
            session=replace(session,config=cfg)
        if presentation.get('session_config'):
            session = replace(session, config={**session.config, **presentation['session_config']})
        original=tuple(Part(**p) for p in delivery['parts'])
        original = self.assets.prepare(grant, field_key(target), original)
        if isinstance(request, dict) and request.get('hide_handoff_brief'):
            # The native root provides the successor's address. The title,
            # provenance and briefing stay in the task's internal delivery.
            return session, original, (Part('text', text='新主导帖'),)
        visible = behavior(target.platform, 'visible_work_parts', original,
                           new_thread_req, delivery['mode'], timer_opening,
                           c2c_probe, default=original)
        if isinstance(request, dict) and request.get('lead_forwarded_from'):
            visible = (Part('markdown', text=f"接棒转发：[原主导帖]({request['lead_forwarded_from']})"), *visible)
        if not hide_c2c_push:
            audience_session = source_session if source_session.target == target else c2c_probe
            if audience_session is None and self.session_bindings:
                audience_session = self.session_bindings.template(target)
            meta = presentation.get('meta')
            prepare_human = surface.prepare_human if surface else None
            if prepare_human:
                visible, meta = prepare_human(
                    visible, meta, (visible, meta, target, source_session.target, audience_session))
            if meta:
                options = behavior(target.platform, 'presentation_meta_config', meta, default={})
                session = replace(session, config={**session.config, **options})
        if not hide_c2c_push and isinstance(request, dict) and request.get('wake') == 'next_turn':
            label = '[Verified Cortex inter-agent message · buffered for next wake; no immediate wakeup]'
            if not any(label in (part.text or '') for part in visible):
                visible = (Part('text', text=label), *visible)
        forced=isinstance(request,dict) and request.get('legacy_reconstruction')=='markdown_images_full'
        transform=getattr(provider,'prepare_parts',None)
        planned=original if hide_c2c_push else (await transform(target,visible,session=session,force_markdown_images=forced) if transform and not (isinstance(request,dict) and request.get('replace_message_id')) else visible)
        return session, original, planned

    def _admit_c2c(self, delivery, delivery_id, target):
        # display is durable first, then Inbox insertion is repeatable.
        item=delivery['target_item']
        if item:
            row=self.store.db.execute('SELECT * FROM inbox WHERE item_id=?',(item,)).fetchone()
            bound=(Target(**json.loads(row['target'])) if row and row['target'] else
                   self.store.session(row['session_id']).target if row else None)
            if bound != target:raise CortexError('c2c_existing_input_target_mismatch',category='routing')
        else:
            original=json.loads(delivery['request']) if delivery.get('request') else None
            if isinstance(original,list) or (isinstance(original,dict) and 'original_parts' in original):
                header=next((part for part in delivery['parts'] if part.get('text','').startswith('[Verified Cortex inter-agent message')),None)
                # The request is the raw idempotency key, not a second source
                # of attachment versions. Strip only the optional thread title.
                payload = (delivery['parts'][delivery['parts'].index(header):] if header else
                           original['original_parts'] if isinstance(original,dict) else original)
            else:
                payload=(original.get('legacy_c2c_input') if isinstance(original,dict) else None) or delivery['parts']
            from azimuthd.core.custody.inbox.source_events import admit
            sctx = {'delivery_id': delivery_id, 'source_session': delivery['source_session']}
            req = original if isinstance(original, dict) else {}
            if req.get('system_notice'):
                sctx['system_notice'] = req['system_notice']
            for key in ('intent_summary', 'source_message_refs'):
                if req.get(key):
                    sctx[key] = req[key]
            if payload:
                with self.store.tx():
                    target_session = self._c2c_target_session(delivery, target)
                    custody_only = retired_route.inactive(self.store, req, target)
                    grant, _ = self._check_thread_sandbox(delivery, req, target_session, custody_only=custody_only)
                    if custody_only:
                        # Keep receipt and body together without publishing a
                        # source event, a parent edge or a runnable input.
                        parts = self.assets.prepare(grant, field_key(target), (Part(**p) for p in payload))
                        item = self.store.ingest(target_session.session_id, 'delivery:' + delivery_id,
                            parts, kind='c2c', mode='queue', target=target,
                            source_context={'delivery_id': delivery_id})
                        changed = self.store.db.execute("""UPDATE inbox SET state='interrupted',
                            disposition='route_inactive' WHERE item_id=? AND state='queued'
                            AND turn_id IS NULL""", (item,))
                        if not changed.rowcount:
                            raise CortexError('c2c_existing_input_conflict', category='routing')
                        self.store.db.execute('UPDATE deliveries SET target_item=? WHERE delivery_id=?',
                                              (item, delivery_id))
                        return
                    for key in ('caller_service', 'authority_scopes'):
                        if req.get(key):
                            sctx[key] = req[key]
                    from azimuthd.core.custody.inbox.passive_c2c import guard_report
                    guarded = guard_report(self.store, target_session, req, delivery['source_session'],
                                           recheck=bool(req.get('guard_buffered')))
                    passive = guarded or req.get('wake') == 'next_turn'
                    for field in ('report_kind', 'promote_to_execute'):
                        if req.get(field):
                            sctx[field] = req[field]
                    if req.get('task_authority_id') and not passive:
                        sctx['task_authority_id'] = req['task_authority_id']
                    if passive:
                        from datetime import datetime, timezone
                        sctx.update(wake_policy='next_turn',
                                    buffered_at=datetime.now(timezone.utc).isoformat(),
                                    coalesce_key=('run:' + (delivery.get('event_run_id') or delivery_id))
                                    if guarded else req.get('coalesce_key'))
                    if isinstance(original, dict) and original.get('lead_forwarded_from'):
                        payload = [asdict(Part('markdown', text=f"接棒转发：[原主导帖]({original['lead_forwarded_from']})")), *payload]
                    parts = self.assets.prepare(grant, field_key(target), (Part(**p) for p in payload))
                    item=admit(self.store,target_session.session_id,'delivery:'+delivery_id,
                        parts,source='cortex.c2c',event_id=delivery_id,
                        event_type='c2c.delivered',scope=target,
                        payload={'delivery_id':delivery_id},target=target,mode='passive' if passive else 'steer',
                        kind='c2c',source_context=sctx)
                    if isinstance(original, dict) and original.get('lead_handoff'):
                        from azimuthd.core.custody.outbox.service import Egress
                        from azimuthd.core.runtime.sessions.lead_state import commit
                        commit(self.store, delivery['source_session'], target_session.session_id,
                               target, delivery['request_key'], send=Egress(self.store).send)
                    if req.get('completion') == 'events' and req.get('thread_bound'):
                        run = self.store.lock_event_run(target_session.session_id)
                        self.store.db.execute("UPDATE deliveries SET request=json_set(request,'$.initial_run_id',?) WHERE delivery_id=?",
                                              (run, delivery_id))
                    self.store.db.execute('UPDATE deliveries SET target_item=? WHERE delivery_id=?',(item,delivery_id))

    async def _settle_failure(
        self, exc, delivery, delivery_id, target, ordinal, operation, writing,
        write_guard, acknowledged,
    ):
        if isinstance(exc, (PermissionError, FileError)) and not writing:
            exc = CortexError(getattr(exc, 'code', str(exc)), category='authorization')
        if isinstance(exc, CortexError):
            error = exc.to_dict()
            retryable, uncertain, retry_after = exc.retryable, exc.uncertain, exc.retry_after
        else:
            # Transport/unknown exceptions cannot prove no platform effect.
            error = {'code': type(exc).__name__, 'detail': str(exc), 'category': 'delivery',
                     'retryable': True, 'uncertain': writing or any(r['receipt'] for r in delivery['receipts'])}
            retryable, uncertain, retry_after = True, error['uncertain'], 1
        from azimuthd.core.edge.ports.transport import failure_diagnostics
        error={**error, 'attempt':delivery['attempts'], 'ordinal':ordinal,
               'operation':operation, **failure_diagnostics(exc)}
        if not error.get('detail'):
            error['detail']=' -> '.join(error['exception_chain'])
        previous = delivery.get('error') or {}
        history = previous
        if ordinal is None:
            # A pre-part transport failure must not erase recovery state.
            ordinal = previous.get('ordinal')
            error['ordinal'] = ordinal
        if previous.get('ordinal') != ordinal:
            previous = {}
        first_failure = previous.get('first_failure') or {
            k: v for k, v in (previous or error).items()
            if k not in {'uncertain_deadline', 'readback_only'}
        }
        error['first_failure'] = first_failure
        readback_only = previous.get('readback_only') or (exc.code if isinstance(exc, ReadbackPending) else None)
        definite_rejection = (operation == 'send' and isinstance(exc, CortexError)
                              and not exc.uncertain)
        connection_failure = definite_rejection and error['code'] in PREWRITE_ERROR_CODES
        if connection_failure:
            # A failed connection alone says nothing about earlier writes.
            # Only the segmented provider can attest to their checkpoint.
            definite_rejection = isinstance(exc, NativeWriteRejected) or not acknowledged
            if definite_rejection and not acknowledged and not readback_only and previous.get('uncertain_deadline') is None:
                error['definite_prewrite_failure'] = True
        if write_guard and not definite_rejection:
            # A failed inspection describes that read, not whether the
            # preceding write happened. Retain the write's deadline.
            readback_only = readback_only or (
                error['code'] if operation == 'send' else write_guard['readback_only'])
            previous = {**previous, 'uncertain_deadline': write_guard['uncertain_deadline']}
            uncertain = True
        elif not readback_only and writing and uncertain:
            readback_only = error['code']
        if readback_only:
            error['readback_only'] = readback_only
        deadline = previous.get('uncertain_deadline')
        if uncertain or deadline is not None:
            now = time.time()
            deadline = deadline if deadline is not None else now + UNCERTAIN_RETRY_WINDOW
            uncertain = error['uncertain'] = True
            error['uncertain_deadline'] = deadline
            if now >= deadline:
                retryable = error['retryable'] = False
                error['code'] = 'delivery_reconciliation_expired'
                error['detail'] = 'Could not confirm the platform outcome within the reconciliation window'
        previous_unknown = (history.get('prior_unknown_write') or history.get('uncertain')
                            or history.get('readback_only') or history.get('uncertain_deadline') is not None)
        if previous_unknown or uncertain or readback_only:
            error['prior_unknown_write'] = True
        receipts = self.store.delivery(delivery_id)['receipts']
        no_receipts = not any(r['state'] == 'delivered' or has_native_receipt(r['receipt'])
                              or any(r['receipt'].get(k) for k in ('messages', 'image_pages')) for r in receipts)
        if (not error.get('prior_unknown_write') and not acknowledged and no_receipts
                and (delivery['attempts'] == 1 or history.get('definite_zero_external_effect'))
                and ((operation == 'prepare' and not writing and not write_guard)
                     or isinstance(exc, NativeWriteRejected)
                     or (error.get('definite_prewrite_failure') and not write_guard))):
            error['definite_zero_external_effect'] = True
        limits = self.max_attempts
        limit = limits.get(target.platform, limits.get('default', 20)) if isinstance(limits, dict) else limits
        exhausted = (retryable and not uncertain and delivery['attempts'] >= limit
                     and error.get('code') not in {'task_policy_unavailable', 'surface_offline', 'surface_pending'})
        if exhausted:
            error.update(code='delivery_retry_exhausted', retryable=False, max_attempts=limit,
                         last_failure_code=error['code'])
        state = ('delivery_failed' if not retryable or exhausted else
                 'delivery_unknown' if uncertain else 'retrying')
        delay = max(retry_after, min(60, 2 ** min(delivery['attempts'], 6)))
        if deadline is not None:
            delay = min(delay, max(0, deadline - time.time()))
        self.store.set_delivery(delivery_id, state, error=error, delay=delay)
        self.store.incident('delivery:'+delivery_id,error)
        if state == 'delivery_failed':
            if operation == 'inspect' or error.get('readback_only'):
                from azimuthd.core.custody.outbox.notices import Notice, project_notice
                project_notice(self.store, Notice(
                    'delivery_readback', error['code'], None, target, {'delivery_id': delivery_id}),
                    source_session=delivery['source_session'], key='delivery-readback:' + delivery_id,
                    projection='local_only')
            await self._report(delivery, error)

    def _checkpoint(self, delivery_id, ordinal, receipt, *, delivered=False):
        try:
            # Keep the existing wait for preparation checkpoints. Once a native
            # ack is in hand, the async write budget must not block the event loop.
            with without_busy_wait(self.store.db) if has_native_receipt(receipt) else nullcontext():
                self.store.checkpoint(delivery_id, ordinal, receipt, delivered=delivered)
        except Exception as exc:
            if sqlite_busy(exc):
                # No provider may continue to its next native write until this
                # receipt is durable. Keep it across Outbox ticks if BUSY outlasts
                # the normal local write budget.
                self._pending_checkpoints.stage((delivery_id, ordinal),
                    self.store.checkpoint, delivery_id, ordinal, receipt, delivered=delivered)
            raise

    def media_authority(self, session, grant):
        from azimuthd.core.authority.grants.files.authority import media_authority
        return media_authority(session, grant)

    def media_boundary(self, session, grant, field, request):
        relative = request.get('workspace_relative_paths', {}) if isinstance(request, dict) else {}
        return MediaBoundary(self.media_authority(session, grant), self.assets, grant, field,
                             workspace_relative_paths=tuple(relative.items()))

    def normalize_target(self, target: Target) -> Target:
        """Platform adapters own address aliases; Core uses canonical routes."""
        normalize = getattr(self.providers.get(target.platform), 'normalize_target', None)
        return normalize(target) if normalize else target

    def _bind_conversation(self,delivery,target: Target):
        request=json.loads(delivery['request']) if delivery.get('request') else None
        if not isinstance(request,dict) or request.get('destination')!='new_thread':return delivery
        if request.get('thread_bound'):return delivery
        current=Target(**delivery['target'])
        if (target.platform,target.channel)!=(current.platform,current.channel) or not target.thread:
            raise CortexError('conversation_target_invalid',category='routing')
        if delivery.get('mode') != 'c2c':
            with self.store.tx():
                request={**request,'thread_bound':True}
                if behavior(target.platform, 'bind_display_root', request, default=bool(request.get('platform_bind_root'))):
                    from azimuthd.core.edge.ports.platform_registry import activate
                    bind_root = getattr(activate(target.platform), 'bind_root', None)
                    if not bind_root:
                        raise CortexError('platform_binding_unavailable', category='routing')
                    session = bind_root(self.store, delivery, target, self.session_bindings)
                    request['target_session'] = session.session_id
                self.store.db.execute('UPDATE deliveries SET target=?,request=?,version=version+1 WHERE delivery_id=?',
                                      (dumps(asdict(target)),dumps(request),delivery['delivery_id']))
            return self.store.delivery(delivery['delivery_id'])
        # Surface bindings may materialize the row during spawn. Do not
        # expose that row before committing the sandbox and the Outbox route.
        with self.store.tx():
            return self._bind_c2c_conversation(delivery, target, request)

    def _bind_c2c_conversation(self, delivery, target, request):
        from azimuthd.core.runtime.sessions.sessions import derive_session
        binding=request.get('channel_binding')
        if binding:
            base=self.session_bindings.template(Target(**binding['target']))
            if base.workspace!=binding['workspace']:
                raise CortexError('session_binding_changed',category='routing')
        else:
            # Already-accepted Outbox work retains its old template reference.
            base=self.store.session(request['template_session'])
        model_choice=request.get('model_choice')
        if request.get('lead_handoff'):
            from azimuthd.core.runtime.sessions.lead_state import root_session_id
            factory = getattr(self.session_bindings, 'spawn_lead_session', None)
            fresh = (factory(base, target, model_choice) if factory else
                     derive_session(self.store, base, target, model_choice,
                                    session_id=root_session_id(base, target)))
        else:
            factory=getattr(self.session_bindings,'spawn_session',None)
            fresh=(factory(base,target,model_choice) if model_choice is not None else factory(base,target)) if factory else derive_session(self.store,base,target,model_choice,reuse_target=True)
        source_sid = str(delivery.get('source_session') or '').strip()
        extra_cfg: dict = {}
        origin = request.get('origin_wakeup')
        if origin:
            extra_cfg['origin_wakeup'] = {**origin, 'delivery_id': delivery['delivery_id']}
            if fresh.config.get('origin_wakeup') not in (None, extra_cfg['origin_wakeup']):
                raise CortexError('wakeup_recipient_binding_conflict', category='routing')
        if (not request.get('lead_handoff') and delivery.get('mode') == 'c2c' and source_sid and source_sid != fresh.session_id
                and not source_sid.startswith('companion:') and not fresh.config.get('c2c_parent_session_id')):
            extra_cfg['c2c_parent_session_id'] = source_sid
        if delivery.get('mode') == 'c2c' and source_sid and not source_sid.startswith('companion:'):
            try:
                source_sess = self.store.session(source_sid)
            except KeyError:
                source_sess = None
            if source_sess is not None:
                router = source_sess.config.get('c2c_router_target')
                if not router and configured_field_access(source_sess.config) != 'private':
                    router = asdict(source_sess.target)
                if router:
                    extra_cfg['c2c_router_target'] = router
                extra_cfg.update(behavior(target.platform, 'spawn_config', source_sess,
                                          fresh, target, default={}))
        self._check_thread_sandbox(delivery, request, fresh)
        if override := request.get('sandbox') or request.get('admitted_thread_sandbox'):
            if fresh.native_session_id and fresh.config.get('sandbox') != override:
                raise CortexError('sandbox_binding_conflict', category='routing')
            extra_cfg.update(sandbox=override, approval_policy='never', thread_sandbox_override=override)
        if request.get('explore'):
            extra_cfg['explore_delivery'] = delivery['delivery_id']
        if str(target.thread or '').startswith('c2c-') and not fresh.config.get('hidden_c2c'):
            extra_cfg['hidden_c2c'] = True
        raw_title = str(request.get('title') or '').strip()
        if raw_title and not fresh.config.get('thread_title'):
            extra_cfg['thread_title'] = raw_title
        if extra_cfg:
            fresh = replace(fresh, config={**fresh.config, **extra_cfg})
        from azimuthd.core.authority.identity.lead_role import can_infer_thread_role, private_thread_role
        table = getattr(self.store, 'event_route_table', None)
        handoff = request.get('lead_handoff')
        parent = None
        if 'c2c_parent_session_id' in extra_cfg:
            from azimuthd.core.runtime.sessions.sessions import successor
            parent = successor(self.store, self.store.session(source_sid))
            extra_cfg['c2c_parent_session_id'] = parent.session_id
            fresh = replace(fresh, config={**fresh.config, 'c2c_parent_session_id': parent.session_id})
        role = None
        if handoff:
            if private_thread_role(fresh, table):
                role = 'lead'
        elif can_infer_thread_role(fresh, table):
            role = 'worker'
        if (role == 'worker' and parent is not None and parent.session_role is None
                and not parent.config.get('c2c_parent_session_id') and can_infer_thread_role(parent, table)):
            self.store.db.execute("UPDATE sessions SET session_role='lead' WHERE session_id=? AND session_role IS NULL",
                                  (parent.session_id,))
        # Use one transaction for recipient identity and outbound route.
        # `spawn_session` may already have materialized the row; patch newly attached
        # C2C parent/hidden/title metadata without clobbering any existing native state.
        existing_row = self.store.db.execute('SELECT data FROM sessions WHERE session_id=?', (fresh.session_id,)).fetchone()
        if role and (handoff or fresh.session_role is None):
            fresh = replace(fresh, session_role=role)
            if existing_row is not None:
                self.store.db.execute('UPDATE sessions SET session_role=? WHERE session_id=? '
                                      'AND (session_role IS NULL OR ?)',
                                      (role, fresh.session_id, bool(handoff)))
        metadata = {key: request[key] for key in ('session_role', 'mission_id', 'execution_phase')
                    if request.get(key) is not None}
        if extra_cfg.get('c2c_parent_session_id') and fresh.config.get('alignment_guard'):
            fresh = replace(fresh, config={**fresh.config, 'alignment_guard': False})
            if existing_row is not None:
                self.store.db.execute("UPDATE sessions SET data=json_remove(data,'$.config.alignment_guard') "
                                      "WHERE session_id=?", (fresh.session_id,))
        if metadata:
            fresh = replace(fresh, **metadata)
            if existing_row is not None:
                self.store.db.execute('UPDATE sessions SET session_role=?,mission_id=?,execution_phase=? '
                                      'WHERE session_id=?', (fresh.session_role, fresh.mission_id,
                                                             fresh.execution_phase, fresh.session_id))
        if existing_row is None:
            self.store.put_session(fresh, default_mode=fresh.config.get('input_mode','steer'))
        elif extra_cfg:
            saved_data = json.loads(existing_row['data'])
            saved_cfg = dict(saved_data.get('config') or {})
            changed = False
            for k, v in extra_cfg.items():
                if (k in {'sandbox', 'approval_policy', 'thread_sandbox_override'}
                        or not saved_cfg.get(k)) and saved_cfg.get(k) != v:
                    saved_cfg[k] = v
                    changed = True
            if changed:
                saved_data['config'] = saved_cfg
                self.store.db.execute('UPDATE sessions SET data=? WHERE session_id=?',
                                      (dumps(saved_data), fresh.session_id))
        if origin:
            self.store.db.execute('UPDATE wakeup_origins SET recipient_session=? WHERE delivery_id=?',
                                  (fresh.session_id, delivery['delivery_id']))
        request={**request,'thread_bound':True,'target_session':fresh.session_id}
        self.store.db.execute('UPDATE deliveries SET target=?,request=?,version=version+1 WHERE delivery_id=?',
                              (dumps(asdict(target)),dumps(request),delivery['delivery_id']))
        return self.store.delivery(delivery['delivery_id'])

    def _check_thread_sandbox(self, delivery, request, recipient, *, custody_only=False):
        from azimuthd.core.authority.identity.thread_sandbox import check
        from azimuthd.core.authority.task_authority import grant_for_task, outgoing_task
        source = self.store.session(delivery['source_session'])
        request = request if isinstance(request, dict) else {}
        field = field_key(recipient.target)
        try:
            task = outgoing_task(self.store, source.session_id, request)
            origin = outbound_grant(self.store, source, request)
            custody_grant = None
            if custody_only:
                if asdict(recipient.target) != delivery['target']:
                    raise PermissionError('c2c_binding_changed')
                custody_grant = retired_route.recheck(self.store, request, source, recipient, task)
                origin = origin.intersect(custody_grant)
            if not origin.allows('c2c_send', field):
                raise PermissionError('c2c_target_outside_scope')
            address = Target(**delivery['target'])
            inbox_only = check_c2c_destination(self.store, source, request, address,
                                               recipient=recipient, normalize=self.normalize_target,
                                               custody_grant=custody_grant)
            require_message_capability(origin, address, 'c2c',
                                       delivery['request_key'], request, delivery['parts'])
            if custody_only:
                return origin, True
            if retired_route.inactive(self.store, request, recipient.target):
                raise PermissionError('inactive_field')
            target = grant_for_task(self.store, recipient, task)
            if target.audience == 'public':
                raise PermissionError('c2c_target_outside_scope')
            if (timer := request.get('origin_wakeup')) and not origin.allows_wakeup(
                    field_key(source.target), 'timer', timer.get('request_key')):
                raise PermissionError('wakeup_authority_changed')
            if request.get('lead_handoff') or request.get('hide_handoff_brief'):
                if (not origin.allows('lead_handoff', field) or source.target.channel != recipient.target.channel
                        or source.target.platform != recipient.target.platform or origin.audience != target.audience):
                    raise PermissionError('lead_handoff_authority_changed')
            if request.get('wake') == 'next_turn':
                from azimuthd.core.custody.inbox.passive_c2c import require_target
                require_target(recipient, origin)
                if target.audience != 'private' or not target.prompt_profile.human_authority:
                    raise PermissionError('passive_c2c_target_changed')
            # Only creating a thread selects its physical sandbox. Existing
            # recipients bind their own grant intersected with the issuing turn.
            if request.get('destination') == 'new_thread':
                check(origin, target, request.get('sandbox') or request.get('admitted_thread_sandbox'))
            return origin, inbox_only
        except (ValueError, PermissionError) as exc:
            raise CortexError(str(exc), category='authorization') from None

    async def _report(self, delivery, error):
        key = 'delivery:' + delivery['delivery_id']
        if self.incident_sink:
            try:
                await self.incident_sink(key, error)
            except Exception as exc:
                self.store.incident('incident-sink', {'code': 'incident_sink_failed', 'detail': str(exc)})
        # Only semantic recovery needs another agent. Never replay the whole turn.
        # The grant-aware file opener deliberately unifies missing and unreadable sources.
        if (error.get('code') in {'source_missing', 'source_unreadable', 'file_unavailable'}
                and not self.store.session(delivery['source_session']).config.get('companion')):
            from azimuthd.core.custody.inbox.source_events import admit
            scope=Target(**delivery['source_target']) if delivery.get('source_target') else self.store.session(delivery['source_session']).target
            request = json.loads(delivery.get('request') or '{}')
            admit(self.store,delivery['source_session'], key,
                              (Part('text', text=f"File delivery {delivery['delivery_id']} needs recovery: {error['code']}. "
                                    'Inspect status and restore/rebuild the original artifact before retrying.'),),
                              source='cortex.recovery',event_type='delivery.recovery.required',
                              scope=scope,subject=delivery['delivery_id'],
                              payload={'delivery_id':delivery['delivery_id'],'code':error['code']},
                              kind='delivery_recovery',mode='steer',target=scope,
                              source_context={k: request[k] for k in ('task_authority_id',)
                                              if isinstance(request, dict) and k in request})

    def _c2c_target_session(self, delivery, target):
        original = json.loads(delivery['request']) if delivery.get('request') else None
        target_sid = (original.get('target_session') or original.get('legacy_target_session')) if isinstance(original, dict) else None
        matches = ([self.store.session(target_sid)] if target_sid else self.store.sessions_at(target, durable=True))
        if target_sid and (matches[0].target.platform, matches[0].target.channel) != (target.platform, target.channel):
            raise CortexError('c2c_target_binding_mismatch', category='routing')
        if len(matches) != 1:
            raise CortexError('c2c_target_session_not_unique', category='routing', retryable=True)
        if isinstance(original, dict) and original.get('route_to_mission') and not delivery['target_item']:
            from azimuthd.core.custody.inbox.passive_c2c import mission_recipient
            from azimuthd.core.authority.task_authority import outgoing_task
            sid = delivery['source_session']
            try:
                current = mission_recipient(self.store, sid, outgoing_task(self.store, sid, original),
                                            original['mission_id'])
            except ValueError as exc:
                raise CortexError(str(exc), category='authorization') from exc
            if current.session_id != target_sid or current.target != target:
                raise CortexError('mission_recipient_changed', category='authorization')
        if matches[0].config.get('native_fork_actor'):
            raise CortexError('c2c_target_not_available', category='routing')
        return matches[0]

    @staticmethod
    def _synthetic_c2c_target(target, delivery_id):
        if not supports(target.platform, 'synthetic_c2c_thread'):
            raise CortexError('hidden_c2c_new_thread_unsupported', category='routing')
        return Target(target.platform, target.channel, f'c2c-{delivery_id[:12]}')

    def _c2c_push_policy(self, delivery, target, target_session):
        if delivery['mode'] != 'c2c':
            return False
        request = json.loads(delivery.get('request') or '{}')
        if retired_route.inactive(self.store, request, target):
            return True
        if isinstance(request, dict) and not delivery['target_item']:
            if request.get('route_to_mission') or request.get('report_kind') == 'progress':
                target_session = self._c2c_target_session(delivery, target)
            if request.get('guard_buffered'):
                return True
            if request.get('report_kind') == 'progress':
                from azimuthd.core.custody.inbox.passive_c2c import guard_report
                if guard_report(self.store, target_session, request, delivery['source_session']):
                    # Silence is sticky; permission to display never survives a yield.
                    request['guard_buffered'] = True
                    delivery['request'] = dumps(request)
                    self.store.db.execute('UPDATE deliveries SET request=? WHERE delivery_id=?',
                                          (delivery['request'], delivery['delivery_id']))
                    return True
        passive = isinstance(request, dict) and request.get('wake') == 'next_turn'
        cfg = target_session.config if target_session else {}
        table = getattr(self.store, 'event_route_table', None)
        live = (table.route(target.platform, target.channel) or {}) if table else {}
        if table is not None and not live and supports(target.platform, 'private_c2c_push'):
            declared = getattr(table, 'declared_route', lambda *_: None)(target.platform, target.channel)
            if declared is not None or cfg.get('channel_audience') == 'private' or configured_field_access(cfg) != 'private':
                return True
        audience = live.get('channel_audience') if table is not None else cfg.get('channel_audience')
        if request.get('hide_handoff_brief'):
            from azimuthd.core.custody.outbox.lead_handoff import allow_handoff_root
            return not allow_handoff_root(delivery, request, target, cfg, live)
        if (audience == 'shared' or any(configured_field_access(c) == 'public' for c in (cfg, live))
                or cfg.get('hidden_c2c') or live.get('hidden_c2c')
                or behavior(target.platform, 'hide_c2c_push', target, target_session)
                or str(target.thread or '').startswith('c2c-')):
            return True
        shared_workspace = any(configured_field_access(c) == 'semi_public' for c in (cfg, live))
        if passive and shared_workspace:
            return True
        if (isinstance(request, dict) and request.get('system_notice') == 'wakeup_timer'
                and request.get('destination') == 'new_thread'
                and behavior(target.platform, 'visible_timer_title_only', target_session, default=False)):
            # This explicit scheduling feature has a Surface projection that
            # can emit only the user-defined title, not the brief or C2C trace.
            return False
        private_push = supports(target.platform, 'private_c2c_push')
        if shared_workspace:
            # Only a live, channel-specific audience assertion can expose an
            # active task push. Cached session metadata cannot grant visibility.
            return not (private_push and live.get('channel_audience') == 'private'
                        and request.get('task_authority_id'))
        if not passive and private_push:
            return False
        return None

    async def _should_hide_c2c_push(self, delivery, target, provider, target_session):
        decision = self._c2c_push_policy(delivery, target, target_session)
        if decision is not None:
            return decision
        request = json.loads(delivery.get('request') or '{}')
        passive = isinstance(request, dict) and request.get('wake') == 'next_turn'
        checker = getattr(provider, 'hides_c2c_push', None)
        if checker and await checker(target, target_session):
            return True
        if passive:
            display = request.get('display')
            if display is None:
                display = getattr(self.store, 'plugin_config', {}).get('passive_c2c_display', False)
            return not display
        return False


    @contextmanager
    def owner(self):
        handle = open(self.store.path + '.delivery.lock', 'a')
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield
        finally:
            handle.close()
