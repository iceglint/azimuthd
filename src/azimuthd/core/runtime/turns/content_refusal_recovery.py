"""Single-stage fresh pull-history recovery for eligible `content_refused` turns."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
import logging
from typing import Any

log = logging.getLogger(__name__)

from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InputItem, Session
from azimuthd.core.edge.ports.platform_registry import behavior as surface_behavior
from azimuthd.core.edge.ports.provider_refusal import (
    DEFAULT_CONTENT_REFUSAL_RECOVERY_MODE,
    content_refusal_recovery_enabled,
    render_content_refusal_retry_directive,
    resolve_content_refusal_recovery,
)

_STRIPPED_RETRY_CONFIG_KEYS = frozenset({
    'native_sessions',
    'prompt_static_seen',
    '_recover_missing_native',
    'native_fork_event',
    'strict_retry_native',
    'context_rebuild_request',
    'continuation_context',
    'reapplied_choice_changed_native_route',
    'qq_snapshot',
    'public_controller_context_text',
    'prompt_plan',
    'turn_instructions',
    '_context_tail_metrics',
})


def is_content_refusal_error(exc: BaseException) -> bool:
    """Return True for a confirmed, non-uncertain `content_refused` error."""
    return (
        isinstance(exc, CortexError)
        and str(exc.code or '').strip().lower() == 'content_refused'
        and not bool(exc.uncertain)
    )


def _is_background_item(source_context: Any) -> bool:
    if not isinstance(source_context, Mapping):
        return False
    return bool(
        source_context.get('caller_service')
        or str(source_context.get('execution_scope') or '').startswith(('incident:', 'companion:'))
    )


def has_turn_visible_delivery(store, session_id: str, turn_id: str) -> bool | None:
    """Return True if a display delivery exists, False if proven absent, or None if verification failed."""
    if store is None or not turn_id:
        return None
    try:
        row = store.db.execute(
            "SELECT 1 FROM deliveries WHERE source_session=? AND mode='display' "
            "AND json_extract(request,'$.source_turn_id')=? LIMIT 1",
            (session_id, turn_id),
        ).fetchone()
        return bool(row)
    except Exception:
        return None


def ineligible_reason(
    session: Session,
    items: Sequence[InputItem],
    *,
    side_effects: bool,
    output_seen: bool,
    interrupting: bool,
    side_effects_unknown: bool = False,
    output_check_failed: bool = False,
) -> str | None:
    """Return a machine-readable skip reason, or None when recovery is allowed."""
    if interrupting:
        return 'interrupted'
    cfg = session.config
    if (
        cfg.get('observation')
        or cfg.get('companion')
        or cfg.get('caller_service')
        or (cfg.get('turn_grant') or {}).get('managed_origin')
        or str(cfg.get('execution_scope') or '').startswith(('incident:', 'companion:'))
        or str(session.session_id or '').startswith('companion:')
    ):
        return 'background_scope'
    if not any(
        getattr(item, 'kind', '') == 'user' and not _is_background_item(getattr(item, 'source_context', None))
        for item in (items or ())
    ):
        return 'non_interactive'
    if side_effects:
        return 'side_effects'
    if side_effects_unknown:
        return 'side_effects_unknown'
    if output_seen:
        return 'output_seen'
    if output_check_failed:
        return 'output_check_unknown'
    return None


def prepare_retry_session(
    session: Session,
    policy: Mapping[str, Any],
    *,
    directive: str,
    base_context: Any,
    base_developer_instructions: Any,
    previous_native_session_id: str | None,
) -> Session:
    """Construct a clean fresh-session retry route locked to the same primary model."""
    cfg = {k: v for k, v in session.config.items() if k not in _STRIPPED_RETRY_CONFIG_KEYS}
    if base_context is not None:
        cfg['context'] = base_context
    else:
        cfg.pop('context', None)
    base_dev = str(base_developer_instructions or '').strip()
    cfg['developer_instructions'] = '\n\n'.join(part for part in (base_dev, directive) if part)
    cfg['native_sessions'] = {}
    # Lock the single recovery attempt to the same primary harness/model so a
    # capacity/quota error on Attempt 2 never switches to an alternate model,
    # while leaving the caller's normal-turn fallback policy untouched.
    cfg['no_fallback'] = True
    cfg['fallback_harnesses'] = []
    cfg['model_fallbacks'] = []
    cfg.pop('fallbacks', None)
    cfg.pop('default_fallbacks', None)
    cfg.pop('fallback_rules', None)
    cfg['_content_refusal_recovery_retry'] = True
    cfg['_content_refusal_omit_history'] = True
    cfg['_content_refusal_retry_directive'] = directive
    cfg['_content_refusal_previous_native'] = previous_native_session_id
    return replace(session, native_session_id=None, config=cfg)


def audit_payload(
    session: Session,
    policy: Mapping[str, Any],
    *,
    reason: str,
    outcome: str,
    attempt: int,
    pointer_only: bool,
    previous_native_session_id: str | None,
    retry_error_code: str | None = None,
) -> dict[str, Any]:
    """Build the `local_only` audit payload for content-refusal recovery."""
    payload: dict[str, Any] = {
        'phase': 'content_refusal_recovery',
        'mode': str(policy.get('mode') or DEFAULT_CONTENT_REFUSAL_RECOVERY_MODE),
        'reason': str(reason or 'content_refused')[:500],
        'outcome': outcome,
        'attempt': attempt,
        'max_attempts': int(policy.get('max_attempts', 1)),
        'fresh_session': bool(policy.get('fresh_session', True)),
        'omit_history': bool(policy.get('omit_history', True)),
        'pointer_only': bool(pointer_only),
        'previous_native_session_id': previous_native_session_id,
        'harness': session.harness,
        'model': session.config.get('model'),
    }
    if retry_error_code:
        payload['retry_error_code'] = retry_error_code
    return payload


async def recover_after_content_refusal(
    worker,
    session: Session,
    effective,
    exc: CortexError,
    *,
    plan,
    event,
    build_retry_plan,
    prepare_attempt,
    reset_attempt_state,
    record_audit,
    attempt_visible_output: bool,
    base_context: Any,
    base_developer_instructions: Any,
    mark_exhausted,
):
    """Run at most one fresh pull-history retry when `exc` is an eligible `content_refused`."""
    policy = resolve_content_refusal_recovery(session.config)
    if not (is_content_refusal_error(exc) and policy['enabled'] and policy['max_attempts'] >= 1):
        raise exc
    def _visible_output_seen() -> bool:
        return bool(attempt_visible_output() if callable(attempt_visible_output) else attempt_visible_output)

    active_driver = getattr(worker.execution, 'active', None)
    driver_side_effects = bool(
        getattr(worker.execution, 'side_effects', False)
        or getattr(active_driver, 'side_effects', False)
    )
    driver_side_effects_unknown = bool(
        getattr(worker.execution, 'side_effects_unknown', False)
        or getattr(active_driver, 'side_effects_unknown', False)
    )
    visible_delivery = has_turn_visible_delivery(worker.store, session.session_id, effective.turn_id)
    driver_output_seen = bool(
        getattr(worker.execution, 'output_seen', False)
        or getattr(active_driver, 'output_seen', False)
        or _visible_output_seen()
        or session.config.get('explicit_final_turn_id') == effective.turn_id
        or (visible_delivery is True)
    )
    prev_native = (
        getattr(active_driver, 'native_session_id', None)
        or getattr(worker.execution, 'native_session_id', None)
        or session.native_session_id
    )
    skip_reason = ineligible_reason(
        session,
        effective.items,
        side_effects=driver_side_effects,
        side_effects_unknown=driver_side_effects_unknown,
        output_seen=driver_output_seen,
        output_check_failed=visible_delivery is None,
        interrupting=effective.turn_id in worker.interrupting,
    )
    if skip_reason is not None:
        try:
            await record_audit(
                audit_payload(
                    session,
                    policy,
                    reason=exc.detail or exc.code,
                    outcome=f'skipped_{skip_reason}',
                    attempt=0,
                    pointer_only=False,
                    previous_native_session_id=prev_native,
                )
            )
        except Exception:
            log.warning(
                'Could not record content-refusal recovery skip audit for turn %s',
                effective.turn_id,
                exc_info=True,
            )
        raise exc

    pending_steers = tuple(getattr(worker.harness, 'pending_steers', ()) or ())
    present_ids = {item.item_id for item in effective.items}
    retry_items = effective.items + tuple(
        item for item in pending_steers if item.item_id not in present_ids
    )
    if callable(getattr(worker.harness, 'close', None)):
        await worker.harness.close()
    if worker.execution is not worker.harness and callable(getattr(worker.execution, 'close', None)):
        await worker.execution.close()
    reset_attempt_state()

    original_items = retry_items
    surface_retry = surface_behavior(
        session.target.platform,
        'content_refusal_retry_items',
        session,
        retry_items,
        plan,
        policy,
        default=None,
    )
    if isinstance(surface_retry, tuple) and len(surface_retry) == 2:
        retry_items, used_pointer_only = surface_retry
    else:
        used_pointer_only = False
    directive = render_content_refusal_retry_directive(policy, pointer_only=bool(used_pointer_only))
    retry_box = replace(effective, items=tuple(retry_items))
    retry_session = prepare_retry_session(
        session,
        policy,
        directive=directive,
        base_context=base_context,
        base_developer_instructions=base_developer_instructions,
        previous_native_session_id=prev_native,
    )
    # A verified trigger can be a pointer even when a later unverified
    # correction keeps its body. Never put the trigger back via Task intent.
    trigger = next((item for item in original_items if item.kind == 'user'), None)
    pointer_trigger = used_pointer_only or (trigger is not None and any(
        item.item_id == trigger.item_id and item.parts != trigger.parts for item in retry_box.items
    ))
    retry_plan = await build_retry_plan(retry_session, retry_box, include_intent=not pointer_trigger)
    retry_session = replace(
        retry_session,
        config={
            **retry_session.config,
            'context': retry_plan.render_context(),
            'turn_instructions': retry_plan.render_turn_instructions(),
            'prompt_plan': retry_plan.to_dict(),
        },
    )
    if not hasattr(worker.harness, 'before_attempt'):
        retry_session = await prepare_attempt(retry_session, items=retry_box.items)
    worker.session = retry_session
    start_audit = audit_payload(
        retry_session,
        policy,
        reason=exc.detail or exc.code,
        outcome='retrying',
        attempt=1,
        pointer_only=bool(used_pointer_only),
        previous_native_session_id=prev_native,
    )
    await event(HarnessEvent('progress', text='', data=start_audit))
    try:
        result = await worker.execution.run(retry_session, retry_box, event)
    except Exception as retry_exc:
        retry_code = getattr(retry_exc, 'code', None) or type(retry_exc).__name__
        refused_again = is_content_refusal_error(retry_exc)
        retry_interrupted = (
            effective.turn_id in worker.interrupting
            or str(retry_code).strip().lower() in {'interrupted', 'canceled', 'inactive_turn'}
        )
        retry_active_driver = getattr(worker.execution, 'active', None)
        retry_visible_delivery = has_turn_visible_delivery(worker.store, session.session_id, effective.turn_id)
        retry_output_seen = bool(
            getattr(worker.execution, 'output_seen', False)
            or getattr(retry_active_driver, 'output_seen', False)
            or _visible_output_seen()
            or session.config.get('explicit_final_turn_id') == effective.turn_id
            or (retry_visible_delivery is not False)
        )
        retry_confirmed_terminal = (
            isinstance(retry_exc, CortexError) and not bool(retry_exc.uncertain)
        )
        if not retry_interrupted and not retry_output_seen and (refused_again or retry_confirmed_terminal):
            mark_exhausted()
        try:
            await record_audit(
                audit_payload(
                    retry_session,
                    policy,
                    reason=exc.detail or exc.code,
                    outcome='failed_refused' if refused_again else 'failed_error',
                    attempt=1,
                    pointer_only=bool(used_pointer_only),
                    previous_native_session_id=prev_native,
                    retry_error_code=str(retry_code),
                )
            )
        except Exception:
            log.warning(
                'Could not record content-refusal recovery failure audit for turn %s',
                effective.turn_id,
                exc_info=True,
            )
        raise
    finally:
        worker.session = session
    await record_audit(
        audit_payload(
            retry_session,
            policy,
            reason=exc.detail or exc.code,
            outcome='recovered',
            attempt=1,
            pointer_only=bool(used_pointer_only),
            previous_native_session_id=prev_native,
        )
    )
    return result


__all__ = [
    'audit_payload',
    'content_refusal_recovery_enabled',
    'has_turn_visible_delivery',
    'ineligible_reason',
    'is_content_refusal_error',
    'prepare_retry_session',
    'recover_after_content_refusal',
    'render_content_refusal_retry_directive',
    'resolve_content_refusal_recovery',
]
