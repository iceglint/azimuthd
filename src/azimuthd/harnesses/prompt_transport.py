"""Existing provider wire guidance and receipt projection."""
from .common import (
    NATIVE_INPUT_IMAGE_GUIDANCE, native_input_image_guidance, native_task_api,
    public_qq_input_image_guidance, public_qq_task_api, resolve_agy_guidance,
)


def accepts_configured_base(harness):
    return harness == 'codex'


def execution_guidance(harness):
    return harness == 'codex'


def receipt_text(plan):
    if plan.harness != 'opencode':
        return ()
    static = '\n\n'.join(block.text for name in ('base_instructions', 'developer_instructions')
                         for block in plan.blocks if block.id == name and block.included and block.text)
    return (('opencode:instructions', static),)


def preview_api_variant(session):
    return 'native-tools' if session.harness == 'agy' and session.config.get('native_http_client') else 'shell'
