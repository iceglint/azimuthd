"""Existing provider wire guidance and receipt projection."""
from azimuthd.harnesses.common.common import NATIVE_INPUT_IMAGE_GUIDANCE, native_input_image_guidance, native_task_api, public_qq_input_image_guidance, public_qq_task_api, resolve_agy_guidance, wait_guidance, agy_wait


def accepts_configured_base(harness):
    return harness == 'codex'


def execution_guidance(harness):
    return harness == 'codex'


def receipt_text(plan):
    if plan.harness in ('agy', 'dsh') and (label := plan.get('prompt_audience')):
        audience = label.metadata['static_version']
        native_wait = agy_wait(audience == 'public') if plan.harness == 'agy' else ''
        return (('transport:wait', wait_guidance(audience == 'public', audience == 'semi_public', native_wait)),)
    if plan.harness != 'opencode':
        return ()
    static = '\n\n'.join(block.text for name in ('base_instructions', 'developer_instructions')
                         for block in plan.blocks if block.id == name and block.included and block.text)
    return (('opencode:instructions', static),)


def preview_api_variant(session):
    return 'native-tools' if session.harness == 'agy' and session.config.get('native_http_client') else 'shell'
