"""Bind Turn cognition operations to the active generation."""
from azimuthd.core.runtime.turns import turn_pipeline as _pipeline
from azimuthd.core.host.composition.worker_inputs import WorkerInputs


class TurnCognition:
    """Resolve projection helpers on use; never retain modules across a generation refresh."""

    @property
    def task_authority(self):
        return TurnBoundaries().task_authority

    @property
    def control(self):
        from azimuthd.core.cognition.projection.context_rebuild import control
        return control

    @property
    def native(self):
        from azimuthd.core.cognition.projection.context_rebuild import native
        return native

    @property
    def history(self):
        from azimuthd.core.cognition.projection import context_rebuild
        return context_rebuild

    @property
    def prompts(self):
        from azimuthd.core.cognition.projection import prompts
        return prompts

    @property
    def instructions(self):
        from azimuthd.core.cognition.projection import instruction_sources
        return instruction_sources

    @property
    def receipts(self):
        from azimuthd.core.cognition.projection import prompt_receipts
        return prompt_receipts

    @property
    def packs(self):
        from azimuthd.core.cognition.projection.instructions import policy_packs
        return policy_packs


    @property
    def native_actor_history(self):
        from azimuthd.core.cognition.projection import native_actor_history
        return native_actor_history

    @property
    def lead_role(self):
        from azimuthd.core.authority.identity import lead_role
        return lead_role


class TurnBoundaries:
    """Use the current generation of custody and authority operations."""

    @property
    def notices(self):
        from azimuthd.core.custody.outbox import notices
        return notices

    @property
    def web(self):
        from azimuthd.core.authority.identity import web_authority
        return web_authority

    @property
    def activity(self):
        from azimuthd.core.custody.outbox import activity
        return activity

    @property
    def ingress(self):
        from azimuthd.core.host.composition import ingress
        return ingress

    @property
    def task_authority(self):
        from azimuthd.core.authority import task_authority
        return task_authority

    @property
    def commentary(self):
        from azimuthd.core.custody.outbox import commentary
        return commentary

    @property
    def outbox(self):
        from azimuthd.core.custody.outbox import service
        return service

    @property
    def surface_ledger(self):
        from azimuthd.core.custody.inbox import surface_ledger
        return surface_ledger


async def run(handler, payload, emit):
    return await _pipeline.run(handler, payload, emit, cognition=TurnCognition(), boundaries=TurnBoundaries(),
                               confirm_consumption=WorkerInputs(handler.store).confirm_consumption)


async def _prepare_turn(handler, payload):
    return await _pipeline._prepare_turn(handler, payload, cognition=TurnCognition())


def __getattr__(name):
    return getattr(_pipeline, name)
