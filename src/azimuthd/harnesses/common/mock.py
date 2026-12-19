"""Deterministic local harness: no native conversation or side effects."""
from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InterruptResult, Part, TurnResult
from azimuthd.core.edge.ports.harness_registry import HarnessRegistration
from azimuthd.core.cognition.projection.prompts import PromptPlan


class MockHarness:
    native_session_id = None
    side_effects = False
    output_seen = False

    def __init__(self, *, transcriber=None):
        pass

    async def run(self, session, box, emit):
        plan = PromptPlan.from_dict(session.config['prompt_plan'])
        context = plan.render_context()
        packs = plan.get('policy_packs')
        present = bool(packs and packs.included and packs.text in context)
        lines = [part.text for item in box.items for part in item.parts if part.text]
        await emit(HarnessEvent('consumed', item_ids=tuple(item.item_id for item in box.items)))
        label = ' (policy packs active)' if present else ''
        return TurnResult((Part('text', text=f'Mock{label}: ' + '\n'.join(lines)),), 'reply', None)

    async def steer(self, turn_id, items):
        raise CortexError('steer_rejected', category='harness')

    async def interrupt(self, turn_id):
        return InterruptResult(frozenset())

    def uncertain_steer_ids(self, turn_id):
        return frozenset()

    async def close(self):
        pass


ADAPTER = HarnessRegistration(MockHarness, prepare_local=lambda session: session, local_failure_uncertain=False)
