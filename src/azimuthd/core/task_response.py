"""Native-input accounting rules shared by Core and harness adapters."""

NO_REPLY = '[[cortex:no-reply]]'
NO_REPLY_MARKERS = {NO_REPLY, '[[slack-c2c:no-reply]]'}
SYSTEM_INPUT_KINDS = frozenset({'c2c', 'observation', 'automatic'})


def input_permits_no_reply(item) -> bool:
    """Use trusted input capability, not the calendar provider's display actor."""
    kind = getattr(item, 'kind', '')
    context = getattr(item, 'source_context', {})
    if kind == 'provider' or (kind == 'automatic' and context.get('origin') in ('scheduled', 'range')):
        return context.get('allow_silent') is True
    return kind in SYSTEM_INPUT_KINDS


STEER_USER_SUBTURN_NOTICE = (
    '[Mid-turn input update: earlier sub-turn output in this turn has NOT been '
    'delivered to the user yet. Incorporate this update and end the turn with the '
    'complete visible user-facing response; do NOT return [[cortex:no-reply]] when '
    'any user input is part of this turn.]'
)
STEER_C2C_SUBTURN_NOTICE = (
    '[Mid-turn input update: earlier sub-turn output in this turn has NOT been '
    'delivered yet. Incorporate this update before finishing the turn.]'
)


def should_include_c2c_no_reply(items) -> bool:
    """Only pure inter-agent/automatic/observation turns may use [[cortex:no-reply]]."""
    items = tuple(items or ())
    return (
        bool(items)
        and any(getattr(item, 'kind', '') in ('c2c', 'automatic') for item in items)
        and all(input_permits_no_reply(item) for item in items)
    )


def steer_notice_for(items, input_kinds: dict | None = None) -> str:
    kinds = set((input_kinds or {}).values()) | {getattr(item, 'kind', 'user') for item in (items or ())}
    if any(kind not in SYSTEM_INPUT_KINDS for kind in kinds):
        return STEER_USER_SUBTURN_NOTICE
    return STEER_C2C_SUBTURN_NOTICE
