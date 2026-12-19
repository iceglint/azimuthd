"""Shared input preparation and native consumption accounting."""
from __future__ import annotations
import sqlite3
from azimuthd.tools.process.environment import discard_env, env_value, mirror_env
from azimuthd.core.edge.ports import paths

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
import json
import os
from pathlib import Path
import re

from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InputItem, Part, ToolActivityEvent, CommentaryEvent, TurnLifecycleEvent, HarnessCustomEvent
from azimuthd.core.capabilities.plugins.plugin_support import PRIVATE_PLUGINS, PUBLIC_PLUGINS
from azimuthd.harnesses.dsh.dsh_provider import DEFAULT_DEEPSEEK_API_KEY_FILE, DEFAULT_DSH_MODEL, configured_base_url, configured_key_file, provider, route_provider
from azimuthd.harnesses.common.errors import TIMEOUT_CODES, classify_harness_error, is_content_refusal
from azimuthd.harnesses.common.custom_provider import codex_route_provider, definition, ensure_direct_no_proxy, resolve_credentials, upstream_model_id

from azimuthd.core.runtime.turns.task_response import NO_REPLY, NO_REPLY_MARKERS, SYSTEM_INPUT_KINDS, input_permits_no_reply, STEER_USER_SUBTURN_NOTICE, STEER_C2C_SUBTURN_NOTICE, should_include_c2c_no_reply, steer_notice_for

MARKER = re.compile(r'^\[cortex-input:([A-Za-z0-9_.:-]+)\]', re.MULTILINE)

from azimuthd.core.runtime.turns.environment import SHARED_PYTHON_ENV, SHARED_AGENT_PATH, clean_persisted_environment, load_env_value, _is_internal_pythonpath, _is_retired_bin

def route_backend(session) -> str:
    cfg = session.config
    return str(cfg.get('preferred_harness') or session.harness or '')


from azimuthd.core.edge.ports.harness_registry import native_key
from azimuthd.core.authority.grant import Audience
from azimuthd.harnesses.common.execution import execution_grant, isolated, access_level

PROVIDER_NATIVE_HARNESSES = frozenset({'agy', 'codex', 'opencode'})


def route_model(session) -> str:
    """Return the effective model for the route this harness attempt will use."""
    cfg = session.config
    backend = route_backend(session)
    route = cfg.get('harnesses', {}).get(backend, {})
    model = cfg.get('model')
    if model is None and isinstance(route, dict):
        model = route.get('model')
    return str(model or '')


def _with_provider_credentials(session, env):
    """Resolve provider credentials that are not persisted in session metadata."""
    cfg = session.config
    backend = route_backend(session)
    custom = (definition(route_provider(cfg), cfg) if backend == 'dsh'
              else definition(codex_route_provider(cfg), cfg) if backend == 'codex' else None)
    from azimuthd.harnesses.common.providers import selected
    from azimuthd.harnesses.common.provider_runtime import codex_env
    from azimuthd.harnesses.common.credential_binder import active_key
    if backend == 'codex' and (selected(cfg, 'codex') or (not custom and (
            cfg.get('_credential_account') or env.get('OPENAI_API_KEY')))):
        return codex_env(cfg, env)
    if backend == 'dsh' and selected(cfg, 'dsh'):
        return env  # DSH owns the transport relay and receives only its local bearer.
    if backend == 'dsh' and (key := active_key(cfg, 'dsh', env)):
        env[provider(route_provider(cfg), cfg).api_key_env] = key
    if custom is not None:
        key_env, key, url = resolve_credentials(custom, env, load_env_value)
        if key:
            env[key_env] = key
        if url and custom.get('base_url_env'):
            env[custom['base_url_env']] = url
        if custom.get('direct_no_proxy') and url:
            ensure_direct_no_proxy(env, url)
    elif backend == 'dsh':
        spec = provider(route_provider(cfg), cfg)
        key_file = configured_key_file(spec, cfg) or spec.default_key_file
        configured_url = configured_base_url(spec, cfg) or load_env_value(key_file, spec.base_url_env)
        if configured_url and not env.get(spec.base_url_env):
            env[spec.base_url_env] = str(configured_url)
        if not env.get(spec.api_key_env):
            key = load_env_value(key_file, spec.api_key_env)
            if key:
                env[spec.api_key_env] = key
    elif backend == 'codex' and route_model(session).lower().startswith('deepseek-') and not env.get('DEEPSEEK_API_KEY'):
        api_key_file = (
            cfg.get('deepseek_api_key_file')
            or cfg.get('dsh_api_key_file')
            or DEFAULT_DEEPSEEK_API_KEY_FILE
        )
        key = load_env_value(api_key_file, 'DEEPSEEK_API_KEY')
        if key:
            env['DEEPSEEK_API_KEY'] = key
    return env


def task_environment(cfg, env):
    grant = execution_grant(cfg)
    for key in ('TASK_TOKEN', 'TASK_API_URL', 'API_BASE_URL', 'PUBLISHED_INGRESS', 'SERVICE_TOKEN',
                'NATIVE_MCP', 'TASK_EXPOSURE', 'SERVICE_INGRESS_URL', 'PUBLIC_SESSION',
                'SEMI_PUBLIC_SESSION', 'PLUGIN_WORKSPACE', 'HOST_OPS'):
        discard_env(env, 'AZIMUTH_' + key)
    env['AZIMUTH_HOST_OPS'] = str(int(bool(grant and grant.allows('host_ops'))))
    context = cfg.get('native_http_context') or {}
    if grant and not isolated(cfg) and not grant.managed_origin and not context.get('exposure'):
        if context.get('api_url'):
            env['AZIMUTH_TASK_API_URL'] = context['api_url']
        if context.get('token'):
            env['AZIMUTH_TASK_TOKEN'] = context['token']


    existing_path = [p for p in env.get('PATH', '').split(':')
                     if p and p.rstrip('/') not in (PUBLIC_PLUGINS, PRIVATE_PLUGINS)]
    plugin_paths = []
    from azimuthd.harnesses.common.execution import launch_path
    projection = launch_path.get()
    if projection and projection[0] == grant:
        plugin_paths = [projection[1]]
    elif grant is None and not isolated(cfg):
        plugin_paths = [PRIVATE_PLUGINS, PUBLIC_PLUGINS]
    existing_path = [p for p in existing_path if p not in plugin_paths]
    # Retain the designated shared interpreter as the first PATH entry.
    env['PATH'] = ':'.join(existing_path[:1] + plugin_paths + existing_path[1:])

def environment(session, *, shared_python_env: Path | None = SHARED_PYTHON_ENV):
    base_env = clean_persisted_environment(os.environ)
    session_env = clean_persisted_environment(session.config.get('environment', {}))
    # A task lease is delivered in the current turn's context / TaskTools, not
    # frozen into a native process that deliberately survives later turns.
    # Never extend a previous lease or leave its token in later shell children.
    env = {**base_env, **session_env}
    if session.config.get('codex_home'):
        env['CODEX_HOME'] = str(session.config['codex_home'])

    custom_venv = session_env.get('VIRTUAL_ENV', '').strip()
    # Keep a single host interpreter for all routes.
    # IM, harness and workspace bindings select identity/source/state, not a
    # private dependency environment. Historical analysis_environment snapshots
    # must not override the host's selected common Python.
    prefix = (shared_python_env if shared_python_env is not None
              and (shared_python_env / 'bin' / 'python').is_file() else None)

    if prefix is not None:
        prefix_bin = str(prefix / 'bin')
        env['VIRTUAL_ENV'] = str(prefix)
        env['CONDA_PREFIX'] = str(prefix)
        env['PYTHONNOUSERSITE'] = '1'
        env.pop('PYTHONHOME', None)
        old_bin = str(Path(custom_venv) / 'bin') if custom_venv else None
        def other_python_bin(value):
            candidate = Path(value)
            return (candidate.name == 'bin' and candidate.parent.resolve() != prefix.resolve()
                    and ((candidate.parent / 'pyvenv.cfg').is_file()
                         or (candidate.parent / 'conda-meta/history').is_file()))
        raw_parts = [p for p in env.get('PATH', '').split(':')
                     if p and p != old_bin and not _is_retired_bin(p) and not other_python_bin(p)]
        if env.get('PYTHONPATH'):
            sources = [p for p in env['PYTHONPATH'].split(':') if p and
                       (not {'site-packages', 'dist-packages'}.intersection(Path(p).parts)
                        or Path(p).resolve().is_relative_to(prefix.resolve()))]
            if sources:env['PYTHONPATH'] = ':'.join(sources)
            else:env.pop('PYTHONPATH', None)
        standard_set = set(SHARED_AGENT_PATH)
        leading_custom: list[str] = []
        for p in raw_parts:
            if p in standard_set or p == prefix_bin:
                break
            if p not in leading_custom:
                leading_custom.append(p)
        ordered: list[str] = []
        for candidate in (*leading_custom, prefix_bin, *SHARED_AGENT_PATH, *raw_parts):
            if candidate and candidate not in ordered:
                ordered.append(candidate)
        env['PATH'] = ':'.join(ordered)
    task_environment(session.config, env)
    tools_cg = env_value('AZIMUTH_TOOLS_CGROUP', '').strip()
    if tools_cg and (Path(tools_cg) / 'cgroup.procs').exists():
        bashenv_raw = env_value('AZIMUTH_TOOL_BASHENV', '').strip()
        shell_raw = env_value('AZIMUTH_TOOL_SHELL', '').strip()
        bashenv_path = Path(bashenv_raw) if bashenv_raw else (Path(__file__).resolve().parents[4] / 'bin' / 'cortex-tool-bashenv.sh')
        shell_path = Path(shell_raw) if shell_raw else (Path(__file__).resolve().parents[4] / 'bin' / 'cortex-tool-shell')
        if bashenv_path.is_file() and shell_path.is_file():
            mirror_env(env, 'AZIMUTH_TOOLS_CGROUP', tools_cg)
            mirror_env(env, 'AZIMUTH_WORKER_PID', str(os.getpid()))
            existing_bashenv = env.get('BASH_ENV', '').strip()
            if existing_bashenv and existing_bashenv != str(bashenv_path):
                mirror_env(env, 'AZIMUTH_USER_BASH_ENV', existing_bashenv)
            env['BASH_ENV'] = str(bashenv_path)
            env['SHELL'] = str(shell_path)
    return _with_provider_credentials(session, env)


def item_text(item: InputItem, *, native_images=False,native_audio=False,image_uris=False,image_tools=False,
              tool_prefix='cortex_task'):
    from azimuthd.core.cognition.projection.prompt_envelope import quote_message_anchors

    actor = ' '.join((item.actor or 'unknown').splitlines())
    header = f'[cortex-input:{item.item_id}] source={item.kind} actor={actor}'
    if item.mode == 'passive':
        header += ' delivery=passive'
        header += f" buffered_at={item.source_context.get('buffered_at', 'unknown')}"
        if item.source_context.get('coalesce_key'):
            header += f" coalesce_key={json.dumps(item.source_context['coalesce_key'], ensure_ascii=False)}"
    if item.kind == 'c2c' and (service := item.source_context.get('caller_service')):
        header += f' caller_service={json.dumps(service, ensure_ascii=False)}'
    text = [header]
    if item.mode == 'passive':
        text.append('[Buffered context from before this wake. The following non-passive input triggers the current turn.]')
    for part in item.parts:
        if part.kind in {'text', 'markdown'}:
            text.append(quote_message_anchors(part.text or ''))
        elif str(part.path or '').startswith('asset://'):
            if part.kind == 'image':
                text.append(f'Input image {part.path!r}: use {tool_prefix}.input_images and '
                            f'{tool_prefix}.view_image with its image_index; this is not a local path.')
            else:
                text.append(f'Attached asset handle: {part.path!r}. Use the authorized assets API.')
        elif part.kind == 'image':
            if not native_images:
                if image_tools:
                    text.append(f'Input image: use {tool_prefix}.input_images and {tool_prefix}.view_image to inspect the actual image. No file path or URL decoding is needed.')
                elif image_uris:
                    text.append(f'Image supplied at local file URI {Path(part.path).absolute().as_uri()!r}. Use a visual tool to inspect it; preserve URI escaping.')
                else:text.append(f'Image supplied at local path {part.path!r}. Use a visual tool to inspect it.')
        elif part.kind == 'audio':
            if native_audio:
                continue
            raise CortexError('audio_not_prepared', 'Native transcription must finish before prompt submission.', category='input')
        else:
            text.append(f'Attached local file: {part.path!r}' + (f' ({part.name})' if part.name else ''))
    if hint := item.source_context.get('_context_tail_hint'):
        text.append(hint)
    return '\n'.join(text)


NATIVE_INPUT_IMAGE_GUIDANCE = (
    'For attached input images (or historical images fetched via GET /v1/media), use cortex_task.input_images and cortex_task.view_image(image_index=...) (re-call input_images after GET /v1/media to get the new index, or open the returned file path directly with read_file). '
    'AGY represents view_image output as a generated native media file; open that exact generated path with read_file for visual inspection.'
)


def native_input_image_guidance(tool_prefix='cortex_task', *, file_read_image=True):
    """Guidance for images inspected through the task MCP tools.

    The AGY wording is preserved verbatim for AGY. A native ACP backend such as
    DSH receives the MCP image result directly, so it never needs a generated
    media path, and a public group's sandbox cannot read host media paths.
    """
    if tool_prefix == 'cortex_task':
        return NATIVE_INPUT_IMAGE_GUIDANCE
    text = (f'For attached input images (or historical images fetched via GET /v1/media), use {tool_prefix}.input_images and {tool_prefix}.view_image(image_index=...) '
            f'(re-call input_images after GET /v1/media to get the new index).')
    if file_read_image:
        text += ' The returned image is also readable from its local path with read_file.'
    return text


def public_qq_input_image_guidance(tool_prefix):
    return f'For attached input images use {tool_prefix}.input_images and {tool_prefix}.view_image(image_index=...).'


def public_qq_task_api(api_url: str, *, tool_prefix='cortex_task', shell_token: str | None = None,
                       has_input_images: bool = False, context_controls=False) -> str:
    from azimuthd.core.cognition.projection.context_rebuild.control import CONTEXT_GUIDANCE

    transport = (f'Use {tool_prefix}.request(method, path, body); current task identity is automatic.'
                 if shell_token is None else f'Use the current task header X-Azimuth-Task: {shell_token}')
    image = (f'; to view an image directly use {tool_prefix}.view_image(reference="<msg_id>:<idx>")'
             if shell_token is None else '')
    help_lookup = (f'{tool_prefix}.help(topic) or ' if shell_token is None else '')
    return '\n'.join((
        '[Cortex task API]',
        f'Base URL: {api_url}. {transport}',
        'GET /v1/history?limit=15 (query/human_only to locate; message_id for full detail).',
        f'GET /v1/media?reference=<msg_id>:<idx>{image}.',
        'POST /v1/send: {request_key,parts:[{kind:"text",text}|{kind:"file",path}],mode:"display"}; omit target for this chat. Check status_url for delivery.',
        'POST /v1/operation: {operation:"reaction",payload:{message_id,emoji_id}} or {operation:"reply.finish",payload:{message?,image_paths?,reaction?,silent?}}. Ordinary final replies are automatic.',
        (f'Read-only help: {help_lookup}GET /v1/help?topic=overview. '
         'Plugins: .cortex/plugins/INDEX.md. Other operations: GET /v1/docs only when needed.'),
        *((CONTEXT_GUIDANCE,) if context_controls else ()),
        *((public_qq_input_image_guidance(tool_prefix),)
          if shell_token is None and has_input_images else ()),
    )) + '\n'


def native_task_api(api_url: str, *, has_input_images: bool = False,
                    tool_prefix='cortex_task', file_read_image=True, public_qq=False, context_controls=False,
                    slack_topic_guidance=False) -> str:
    prefix = tool_prefix
    if public_qq:
        return public_qq_task_api(api_url, tool_prefix=prefix, has_input_images=has_input_images,
                                  context_controls=context_controls)
    if has_input_images:
        image_line = native_input_image_guidance(prefix, file_read_image=file_read_image) + ' '
    else:
        image_line = ('To inspect historical message media referenced as [image: <msg_id>:<idx>], call GET /v1/media?reference=<msg_id>:<idx> first '
                      f'(then use {prefix}.input_images + {prefix}.view_image'
                      + (' or open the returned local path with read_file)' if file_read_image else ')')
                      + '; do not assume an unreferenced message contains an image. ')
    text = ('[Cortex task API]\nBase URL: ' + api_url + '\n'
        f'Use {prefix}.request(method="GET", path="/v1/docs") first when using platform-specific POST /v1/operation schemas; for QQ message IDs/timestamps or older chat history use GET /v1/history?limit=15 (query/human_only to locate; message_id for full detail). '
        'For channel/group event subscriptions, see GET /v1/docs and use GET/POST /v1/subscriptions or GET/PUT/DELETE /v1/subscriptions/{id}. '
        'Pass request JSON directly as body. Current task identity is supplied automatically; no token, shell, curl or BypassSandbox is needed.\n'
        f'Read-only live help: {prefix}.help(topic), or GET /v1/help?topic=overview.\n'
        'For an installed service Skill use {prefix}.plugin(command="cortex-<name>", args=["--help"]) to discover its CLI, then call it with the normal argument list. The host attaches the current task identity and keeps files inside this workspace. Existing published_service callers continue to work. '
        'Session memory budget starts at 1 GiB (default/1g; shared pool 8 GiB): plan quota by workload before high-memory steps to avoid cgroup OOM kills, or downscale for light tasks. '
        'Tiers: light/512m (512 MiB), default/1g (1 GiB), medium/2g (2 GiB), heavy/4g (4 GiB), max/6g (6 GiB). '
        'Use azimuthctl memory status [--session <child_session_id>], azimuthctl memory request <tier_or_size> [--session <child_session_id>] --reason "...", azimuthctl memory release [--session <child_session_id>] (or {prefix}.request POST /v1/memory with {"tier":"4g","reason":"...","session_id":"optional"} / {"action":"release"}), and release back to 1g when heavy work completes. '
        'For long local jobs use azimuthctl job submit and subscribe to its exact Waitpoint; for managed GPU jobs or child threads use their completion events or authorized C2C return. Use azimuthctl watch timer (or {prefix}.request POST/GET/DELETE /v1/wakeups) for clock reminders. Finish this Turn instead of blocking on long waits. '
        'For repeated demand on the same active task, a periodic timer requires an interval of at least 180 seconds, 2–12 fires, and exactly one authorized run or Waitpoint binding. It retires at the next scheduled tick after settlement; cancel on topic change. Do not poll by default. '
        + image_line +
        'HTTP and tool errors are results to inspect while continuing the user request. '
        'Final text is automatically delivered. To actively compress a QQ reply or message (text, images, or mixed text+images) into a merged-forward card, use POST /v1/operation reply.finish/observation.finish with forward=true or forward_parts (optional forward_meta={source?,summary?,prompt?,news?}) to own the final reply, or POST /v1/send with qq_forward=true (optional qq_forward_meta). Use the current docs for optional presentation or reactions; retired QQ send_final/report_progress/add_reaction tools are not present. '
        'Accepted (202) is not delivered; query the returned status_url until confirmed. '
        'These tools preserve the current task permissions and do not add action authority.\n')
    if context_controls:
        from azimuthd.core.cognition.projection.context_rebuild.control import CONTEXT_GUIDANCE, SLACK_TOPIC_GUIDANCE
        text += CONTEXT_GUIDANCE + (' ' + SLACK_TOPIC_GUIDANCE if slack_topic_guidance else '') + '\n'
    return text.replace('{prefix}', prefix)


def prompt_for(items, context='',*,image_uris=False,image_tools=False,tool_prefix='cortex_task',
               native_images=False, native_audio=False):
    return '\n\n'.join(([context] if context else []) + [item_text(item,native_images=native_images,native_audio=native_audio,
                                                             image_uris=image_uris,image_tools=image_tools,
                                                             tool_prefix=tool_prefix) for item in items])


def render_user_context(session, *, task_mcp: bool, has_input_images: bool = False,
                        tool_prefix: str = 'cortex_task', file_read_image: bool = True) -> str:
    """Render user-role context blocks from structured prompt_plan (or raw context)."""
    cfg = session.config
    raw_plan = cfg.get('prompt_plan')
    target_variant = 'native-tools' if task_mcp else 'shell'
    if isinstance(raw_plan, dict) and isinstance(raw_plan.get('blocks'), list):
        from azimuthd.core.cognition.projection.prompts import PromptPlan
        raw_plan = PromptPlan.from_dict(raw_plan)
    if hasattr(raw_plan, 'render_context'):
        return raw_plan.render_context(task_api_variant=target_variant, has_input_images=has_input_images,
                                       continuation=bool(cfg.get('prompt_static_seen')),
                                       seen=cfg.get('prompt_static_seen'),
                                       tool_prefix=tool_prefix, file_read_image=file_read_image)
    context_text = str(cfg.get('context') or '')
    if task_mcp and '[Cortex task API]' in context_text:
        from azimuthd.core.cognition.projection.context_rebuild.control import context_controls
        api_url = cfg.get('native_http_context', {}).get('api_url', 'http://127.0.0.1:18184')
        context_text = context_text.rsplit('[Cortex task API]', 1)[0] + native_task_api(
            api_url, has_input_images=has_input_images, tool_prefix=tool_prefix,
            file_read_image=file_read_image, public_qq=session.target.platform == 'qq' and access_level(cfg) == Audience.PUBLIC,
            context_controls=context_controls(session), slack_topic_guidance=session.target.platform == 'slack')
    return context_text


def render_turn_instructions(session):
    cfg = session.config
    text = cfg.get('turn_instructions')
    seen = cfg.get('prompt_static_seen')
    plan = cfg.get('prompt_plan')
    if not text or not seen or not plan:
        return text
    if isinstance(plan, dict):
        from azimuthd.core.cognition.projection.prompts import PromptPlan
        plan = PromptPlan.from_dict(plan)
    full = plan.render_turn_instructions()
    # The pipeline may append a live grant projection. Never cache that suffix.
    if not full or not text.startswith(full):
        return text
    return (plan.render_turn_instructions(seen=seen) + text[len(full):]).strip()


def resolve_turn_guidance(session, *, system_prompt_applied: bool, task_mcp: bool, has_input_images: bool = False,
                          tool_prefix: str = 'cortex_task', file_read_image: bool = True,
                          native_wait: str = '') -> str:
    """Prepend Cortex's current-turn envelope; never put it in native system state."""
    cfg = session.config
    if cfg.get('internal_reuse_gate'):
        return ''
    context_text = render_user_context(session, task_mcp=task_mcp, has_input_images=has_input_images,
                                       tool_prefix=tool_prefix, file_read_image=file_read_image)
    turn = render_turn_instructions(session) or cfg.get('public_controller_context_text') or ''
    static = '' if system_prompt_applied else static_system_prompt(session)
    audience = access_level(cfg)
    if audience == Audience.PRIVATE:
        context_text = re.sub(r'(?m)^线程内工具复用观察与沉淀要求：\n(?:- [^\n]*\n)+', '', context_text)
    from azimuthd.core.cognition.projection.prompts import _text_version
    extra = wait_guidance(audience == Audience.PUBLIC, audience == Audience.SEMI_PUBLIC, native_wait)
    if cfg.get('prompt_static_seen', {}).get('transport:wait') == _text_version(extra):
        extra = ''
    return '\n\n'.join(filter(None, (static, turn, context_text, extra)))


def wait_guidance(public, semi_public, native_wait):
    reuse = ''
    if not (public or semi_public):
        reuse = ('工具复用：优先复用已有工具。临时脚本复用候选由运行时记账；'
                 '需要固化时按工作线程分工处理，不为沉淀而延迟正常回复。')
    return '\n\n'.join(filter(None, (reuse, native_wait)))


def resolve_agy_guidance(session, **options) -> str:
    """AGY's native command lifecycle is not shared by other Harnesses."""
    return resolve_turn_guidance(session, native_wait=agy_wait(access_level(session.config) == Audience.PUBLIC), **options)


def agy_wait(public):
    wait = (
        'AGY 原生命令等待：run_command 返回原生后台任务 ID 后，普通非交互命令等完成通知，'
        '不连续调用 manage_task(status) 或读任务日志来等结果。若没有其他独立工作，'
        f'用 {NO_REPLY} 暂交还原生执行权；Cortex 保持当前回合等待通知，在通知后继续并正常交付结果。'
        '这不是取消任务，也不需要为原生命令再设唤醒。交互输入、取消及异常排查时可按需管理任务。'
    )
    if not public:
        wait += ' 已托管的长作业或子线程则使用各自已有的完成事件或 C2C 回传，不要把它当成原生命令等待。'
    return wait


def static_system_prompt(session) -> str:
    from azimuthd.core.cognition.projection.instruction_sources import without_foreign_base
    cfg = without_foreign_base(session).config
    return '\n\n'.join(str(cfg[k]) for k in ('base_instructions', 'developer_instructions') if cfg.get(k))


async def prepare_audio(session, items, transcriber=None, *, emit=None):
    """Text-only transport projection; never remove original Inbox audio."""
    from azimuthd.core.capabilities.media.error_presentation import NO_AUDIO
    if not any(p.kind == 'audio' for item in items for p in item.parts):
        return items
    if transcriber is None:raise CortexError('audio_not_prepared', NO_AUDIO, category='input', uncertain=False)
    result = []
    for item in items:
        parts = []
        audio_index = 0
        prepared_indices={entry['part_index'] for entry in item.source_context.get('prepared_audio',[])}
        for part_index,part in enumerate(item.parts):
            if part_index in prepared_indices:continue
            if part.kind == 'audio':
                async def recognize():
                    return await _recognize_part(session, item, part, audio_index, transcriber, emit)
                prepare = getattr(transcriber, 'prepare_input', None)
                text = (await prepare(item, part_index, audio_index, recognize)
                        if prepare else await recognize())
                audio_index += 1
                parts.append(Part('text', text='Audio transcript:\n' + text))
            else:
                parts.append(part)
        result.append(replace(item, parts=tuple(parts)))
    return tuple(result)


async def _recognize_part(session, item, part, audio_index, transcriber, emit):
    reader=getattr(transcriber,'available',None)
    text=reader(session,item.item_id,audio_index,part.path) if reader else None
    if text is None:
        if emit:
            await emit(ToolActivityEvent(call_id=f'audio:{item.item_id}:{audio_index}',
                phase='running', tool_name='audio_transcription',
                title='正在转写语音', operation='read',
                data={'stage':'audio_transcription',
                      'item_id':item.item_id,'ordinal':audio_index}))
        try:
            text = await transcriber.transcribe(Path(part.path))
        except CortexError:
            raise
        except Exception as exc:
            code = str(exc) or type(exc).__name__
            deterministic = code in {'voice_no_speech', 'voice_audio_track_missing'}
            # A platform-native transcript can finish while local
            # recognizers are exhausted. Give that authoritative
            # source its configured bounded window before failing.
            if reader and not deterministic:
                try:
                    text = await asyncio.to_thread(
                        reader, session, item.item_id, audio_index, part.path,
                        recovery=True,
                    )
                except Exception:
                    text = None
            if text is None:
                raise CortexError(
                    'VoiceUnavailable' if type(exc).__name__ == 'VoiceUnavailable' else type(exc).__name__,
                    code,
                    category='input',
                    retryable=not deterministic,
                    uncertain=False,
                ) from exc
        finally:
            metrics = getattr(transcriber, 'record_metrics', None)
            if metrics:
                metrics(session, item.item_id, audio_index, part.path)
        if emit:
            await emit(ToolActivityEvent(call_id=f'audio:{item.item_id}:{audio_index}',
                phase='completed', tool_name='audio_transcription',
                title='语音转写完成', operation='read',
                data={'stage':'audio_transcription',
                      'item_id':item.item_id,'ordinal':audio_index}))
    if not isinstance(text, str) or not text.strip():
        raise CortexError('voice_no_speech', '未识别到清晰语音，请重录或补发文字。', category='input')
    recorder=getattr(transcriber,'record',None)
    if recorder:recorder(session,item.item_id,audio_index,part.path,text)
    return text


class Consumption:
    def __init__(self):
        self.pending = set()
        self.consumed = set()
        self.emit = None
        self.native_session_id = None
        self.side_effects = False
        self.side_effects_unknown = False
        self.output_seen = False
        self.echo = ''
        self._uncertain_steer_ids = None
        self._turn_session = None
        self._turn_timeout_seconds = 1800.0
        self._turn_deadline = None
        self._turn_budget = None

    def init_turn_deadline(self, session) -> float | None:
        timeout = session.config.get('turn_timeout', 1800)
        self._turn_timeout_seconds = None if timeout is None else float(timeout)
        if self._turn_timeout_seconds is None:
            self._turn_deadline = None
            return None
        self._turn_deadline = session.config.get('turn_deadline')
        if self._turn_deadline is None:
            self._turn_deadline = asyncio.get_running_loop().time() + self._turn_timeout_seconds
        return self._turn_deadline

    @asynccontextmanager
    async def turn_timeout_scope(self):
        if self._turn_timeout_seconds is None:
            yield None
            return
        if self._turn_deadline is None:
            self._turn_deadline = asyncio.get_running_loop().time() + self._turn_timeout_seconds
        async with asyncio.timeout_at(self._turn_deadline) as budget:
            self._turn_budget = budget
            try:
                yield budget
            finally:
                if self._turn_budget is budget:
                    self._turn_budget = None

    def extend_turn_deadline_for_items(self, items) -> float | None:
        if self._turn_timeout_seconds is None or not any(getattr(it, 'kind', '') == 'user' for it in (items or ())):
            return self._turn_deadline
        candidate = asyncio.get_running_loop().time() + self._turn_timeout_seconds
        new_deadline = max(self._turn_deadline, candidate) if self._turn_deadline is not None else candidate
        self._turn_deadline = new_deadline
        if self._turn_budget is not None:
            self._turn_budget.reschedule(new_deadline)
        return new_deadline

    def _restore_turn_deadline(self, deadline: float | None) -> None:
        self._turn_deadline = deadline
        if self._turn_budget is not None and deadline is not None:
            self._turn_budget.reschedule(deadline)

    def hold_pre_submission_steer(self, turn_id, items):
        if (turn_id != getattr(self, 'control_turn_id', None) or self.cancel_requested
                or getattr(self, 'submitted', False)
                or self.run_task is None or self.run_task.done()):
            return False
        for item in items:
            self._pre_submission_steers[item.item_id] = item
        return True

    async def merge_pre_submission_steers(self, items, prepare):
        present = {item.item_id for item in items}
        while extra := tuple(item for key, item in self._pre_submission_steers.items() if key not in present):
            items = tuple(items) + tuple(await prepare(extra))
            present.update(item.item_id for item in extra)
        return items

    async def run(self, session, box, emit):
        active = getattr(self, 'run_task', None)
        if active is not None and not active.done():
            raise CortexError('concurrent_turn', category='harness')
        self.control_turn_id = box.turn_id
        self._pre_submission_steers = {}
        self.cancel_requested = False
        self.submitted = False
        self._turn_session = session
        self.reset(box.items, emit)
        self.run_task = asyncio.create_task(self._run(session, box, emit))
        try:
            return await self.run_task
        except BaseException:
            # Every backend owns native execution beyond this Python waiter.
            # Error classification happens inside _run before teardown; stopping
            # the native process never makes prior effects safe to replay.
            if self.submitted and not getattr(self, 'terminal', False):
                await self._stop_unfinished_native()
            raise

    async def _stop_unfinished_native(self):
        # Backends without a reconciled native cancellation receipt retire the
        # existing driver and preserve only its durable conversation history.
        await self.close()

    async def stop_preparation(self, turn_id):
        if turn_id != getattr(self, 'control_turn_id', None) or self.submitted:
            return None
        self.cancel_requested = True
        if self.run_task is not None and not self.run_task.done():
            self.run_task.cancel()
            await asyncio.gather(self.run_task, return_exceptions=True)
        from azimuthd.core.edge.ports.contracts import InterruptResult
        return InterruptResult(frozenset(self.consumed))

    def reset(self, items, emit):
        self.pending = {item.item_id for item in items}
        self.prompt_item_ids = frozenset(self.pending)
        self.prompt_static_receipt = None
        self.input_kinds = {item.item_id: item.kind for item in items}
        self.input_items = {item.item_id: item for item in items}
        self.quiet_boundary = None
        self.reply_items = set()
        self.consumed = set()
        self.subturn_covered = set()
        self.emit = emit
        self.side_effects = False
        self.side_effects_unknown = False
        self.output_seen = False
        self.echo = ''
        self._uncertain_steer_ids = None

    def uncertain_steer_ids(self, turn_id):
        """Return item IDs that may have entered native execution without a terminal receipt."""
        if turn_id != getattr(self, 'control_turn_id', None):
            return frozenset()
        if getattr(self, '_uncertain_steer_ids', None) is not None:
            return self._uncertain_steer_ids
        if not getattr(self, 'submitted', False) or getattr(self, 'terminal', False):
            return frozenset()
        return frozenset(self.pending - self.consumed)

    def with_prompt_receipt(self, session, *, task_mcp: bool, has_input_images: bool):
        """Select against the native ID that actually started and stage its receipt."""
        from dataclasses import replace
        from azimuthd.core.cognition.projection.prompts import PromptPlan
        from azimuthd.core.cognition.projection.prompt_receipts import scope_for

        cfg = session.config
        plan = cfg.get('prompt_plan')
        if isinstance(plan, dict):
            plan = PromptPlan.from_dict(plan)
        native = self.native_session_id
        if not isinstance(plan, PromptPlan) or not native:
            return session
        if native != session.native_session_id:
            # e.g. an AGY resume whose database disappeared.
            cfg = {**cfg, 'prompt_static_seen': {}}
        variant = 'native-tools' if task_mcp else 'shell'
        blocks = plan.receipt_blocks(task_api_variant=variant, has_input_images=has_input_images)
        if blocks:
            self.prompt_static_receipt = {'scope': scope_for(session, native), 'blocks': blocks}
        return replace(session, config={**cfg, 'prompt_plan': plan})

    def add_inputs(self, items):
        self.pending.update(item.item_id for item in items)
        self.input_kinds.update({item.item_id: item.kind for item in items})
        if not hasattr(self, 'input_items'):
            self.input_items = {}
        self.input_items.update({item.item_id: item for item in items})

    def note_reply(self, text, key, *, covered=None):
        if key not in self.reply_items:
            self.reply_items.add(key)
            if text.strip() in NO_REPLY_MARKERS:
                # Causal reply coverage need not wait for a durable consumption
                # receipt. Keep it immutable so replaying an old reply cannot
                # silently cover an input that arrived after that reply.
                self.quiet_boundary = frozenset(self.consumed if covered is None else covered)

    async def response_progress(self, delta, buffered, **data):
        candidate = buffered.strip()
        if any(marker.startswith(candidate) for marker in NO_REPLY_MARKERS):
            return
        await self.progress(delta, **data)

    def _turn_diff_enabled(self) -> bool:
        session = getattr(self, '_turn_session', None) or getattr(self, 'session', None) or getattr(self, '_session', None)
        if session is None:
            return True
        if 'turn_diff' in session.config:
            return bool(session.config['turn_diff'])
        return True

    def _explicit_final_state(self, *, allow_qq_forward=False) -> tuple[bool, bool]:
        session = getattr(self, '_turn_session', None) or getattr(self, 'session', None) or getattr(self, '_session', None)
        turn_id = getattr(self, 'control_turn_id', None) or getattr(self, 'turn_id', None) or getattr(self, 'cortex_turn_id', None)
        if session is None or not turn_id:
            return False, False
        if session.config.get('explicit_final_turn_id') == turn_id:
            return True, bool(session.config.get('explicit_final_silent'))
        core_db = session.config.get('core_db')
        if core_db:
            from azimuthd.core.runtime.sessions.store_queries import has_unovertaken_display, persisted_session_payload
            try:
                row = persisted_session_payload(core_db, session.session_id)
                if (allow_qq_forward and session.target.platform == 'qq' and not session.target.thread
                        and session.config.get('qq_thread_mode') == 'coordinator'
                        and access_level(session.config) != Audience.PUBLIC and not session.config.get('ephemeral')
                        and has_unovertaken_display(core_db, session.session_id, turn_id,
                                                    session.target.platform, session.target.channel, 'qq_forward')):
                    return True, True
                if row:
                    cfg = (json.loads(row) or {}).get('config') or {}
                    if cfg.get('explicit_final_turn_id') == turn_id:
                        return True, bool(cfg.get('explicit_final_silent'))
            except Exception:
                pass
        return False, False

    def result(self, text, native_session_id, *, patch='', source='codex'):
        from azimuthd.core.edge.ports.contracts import TurnResult
        session = getattr(self, '_turn_session', None) or getattr(self, 'session', None) or getattr(self, '_session', None)
        if session is not None and text.strip() in NO_REPLY_MARKERS | {''}:
            database = session.config.get('core_db')
            turn_id = getattr(self, 'control_turn_id', None) or getattr(self, 'turn_id', None) or getattr(self, 'cortex_turn_id', None)
            if database and turn_id:
                from azimuthd.core.runtime.sessions.store_queries import user_inputs_transferred
                try:
                    if user_inputs_transferred(database, turn_id):
                        return TurnResult(disposition='no_reply', native_session_id=native_session_id)
                except (OSError, ValueError, sqlite3.Error):
                    pass
        is_obs = bool(session and session.config.get('observation'))
        explicit_done, explicit_silent = self._explicit_final_state(allow_qq_forward=text.strip() in NO_REPLY_MARKERS)
        parts = []
        subturn_cov = getattr(self, 'subturn_covered', None) or set()
        if text.strip() in NO_REPLY_MARKERS:
            if self.quiet_boundary is not None and (self.consumed - self.quiet_boundary - subturn_cov):
                raise CortexError('no_reply_precedes_new_input', category='harness')
            if not is_obs and not explicit_done and any(
                key not in subturn_cov and not input_permits_no_reply(self.input_items.get(key))
                for key in self.consumed
            ):
                raise CortexError('no_reply_would_drop_owner_input', category='harness')
        elif not text.strip():
            if not is_obs and not explicit_done:
                raise CortexError('empty_response', category='harness')
        else:
            parts.append(Part('markdown', text=text))
        if patch.strip() and self._turn_diff_enabled():
            parts.append(Part('diff',files=structured_diff(patch),source=source))
        disposition = 'reply' if (parts or (explicit_done and not explicit_silent)) else 'no_reply'
        return TurnResult(tuple(parts), disposition, native_session_id)

    async def confirm(self, ids):
        new = set(ids) & self.pending - self.consumed
        if new:
            self.consumed.update(new)
            data = {}
            receipt = getattr(self, 'prompt_static_receipt', None)
            if receipt and new & self.prompt_item_ids:
                from azimuthd.core.cognition.projection.prompt_receipts import RECEIPT
                data[RECEIPT] = receipt
                self.prompt_static_receipt = None
            await self.emit(HarnessEvent('consumed', item_ids=tuple(sorted(new)), native_session_id=self.native_session_id, data=data))

    async def progress(self, text='', **data):
        phase=data.get('phase')
        common={'text':text,'native_session_id':self.native_session_id,'data':data}
        if phase=='tool' or data.get('item_type'):
            from azimuthd.core.runtime.turns.tool_activity import tool_activity_event
            session=getattr(self,'_turn_session',None)
            event=tool_activity_event(text,native_session_id=self.native_session_id,data=data,
                                      default_cwd=getattr(session,'workspace',None))
        elif phase=='commentary':event=CommentaryEvent(**common)
        elif phase=='thinking':event=TurnLifecycleEvent(**common,phase='thinking')
        elif phase=='assistant':event=HarnessEvent('progress',**common)
        else:event=HarnessCustomEvent(**common,event_name=str(phase or 'progress'),summary=text or str(phase or 'progress'),raw_meta=data)
        await self.emit(event)

    async def echo_chunk(self, text, *, done=False):
        self.echo += text
        await self.confirm(MARKER.findall(self.echo))
        if done:
            self.echo = ''

    def error(self, exc, *, submitted):
        from azimuthd.harnesses.common.capacity import NativeTurnError
        if isinstance(exc, NativeTurnError):
            return exc
        failure = classify_harness_error(exc)
        detail = str(getattr(exc, 'detail', None) or exc) or type(exc).__name__
        if isinstance(exc, CortexError):
            if exc.category != 'harness' or exc.code == failure.code:
                return exc
            return CortexError(failure.code, detail, category=exc.category,
                               retryable=failure.retryable and not exc.uncertain, uncertain=exc.uncertain)
        # A structured provider refusal can prove a terminal response. A
        # disconnected process/read deadline after submission cannot.
        received_refusal = ((failure.cooldown_eligible or failure.code == 'content_refused') and (
            type(exc).__name__ == 'AppServerResponseError'
            or (type(exc).__name__ in {'AgyAcpError', 'DshError'}
                and (getattr(exc, 'rpc_error', None) or getattr(exc, 'status', None) == 'FAILED'))))
        unknown = submitted and not (getattr(self, 'terminal', False) or received_refusal)
        # AGY cannot silently replay an unconfirmed submitted RPC, even when
        # the process stopped before streaming visible activity.
        uncertain = unknown and (getattr(self, 'requires_terminal_receipt', False) or self.side_effects or getattr(self, 'output_seen', False))
        return CortexError(failure.code, detail, category='harness',
                           retryable=failure.retryable and not uncertain, uncertain=uncertain)


async def settle(task, timeout=10):
    """Wait for native stop; cancelling the Python task is not a stop receipt."""
    if task is None:
        return True
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout)
    except TimeoutError:
        return False
    except BaseException:
        pass
    return task.done()


def structured_diff(patch):
    """Keep every native patch byte, partitioned by file rather than rendered."""
    result=[]
    for section in re.split(r'(?=^diff --git )',patch,flags=re.M):
        if not section:continue
        before=re.search(r'^--- (.+)$',section,re.M)
        after=re.search(r'^\+\+\+ (.+)$',section,re.M)
        path=(after or before).group(1).split('\t',1)[0] if (after or before) else ''
        if path=='/dev/null' and before:path=before.group(1).split('\t',1)[0]
        if path.startswith(('a/','b/')):path=path[2:]
        status='deleted' if after and after.group(1)=='/dev/null' else 'added' if before and before.group(1)=='/dev/null' else 'modified'
        lines=section.split('\n')
        result.append({'path':path,'status':status,
            'additions':sum(line.startswith('+') and not line.startswith('+++') for line in lines),
            'deletions':sum(line.startswith('-') and not line.startswith('---') for line in lines),'patch':section})
    return tuple(result)


def classify_failure_code(value) -> str:
    return classify_harness_error(value).code


def task_mcp_command(context):
    """Select the transport at the host, before a harness sanitizes its env."""
    import sys
    from azimuthd.tools.process.native_runtime import runtime_path

    source = Path(__file__).resolve().parents[4] / 'bin' / 'cortex-task-mcp.py'
    if not source.is_file() and (client := context.get('client')):
        source = Path(client).with_name('cortex-task-mcp.py')
    launcher = [str(source)] if source.is_file() else ['-m', 'azimuthd.core.edge.http.task_mcp']
    command, prefix = sys.executable, ['-I', '-B', *launcher, '--python-backend']
    if (binary := runtime_path('mcp-stdio')) and (not context.get('exposure') or 'profile' in context['exposure']):
        from azimuthd.core.edge.http.task_mcp import TaskTools, native_args
        tools = TaskTools(context['database'], context['session_id'], context['api_url'],
                          context.get('exposure'), generation=context.get('generation'))
        command, prefix = binary, native_args(tools, source if source.is_file() else None)
    args = [*prefix, '--database', str(context['database']),
            '--session', str(context['session_id']), '--api-url', str(context['api_url'])]
    if context.get('exposure'):
        args.extend(['--exposure', json.dumps(context['exposure'], separators=(',', ':'))])
    if context.get('generation'):
        args.extend(['--generation', context['generation']])
    return {'command': command, 'args': args}
