"""Shared input preparation and native consumption accounting."""
from __future__ import annotations
from cortex import paths

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
import json
import os
from pathlib import Path
import re

from cortex.contracts import (CortexError,HarnessEvent,InputItem,Part,ToolActivityEvent,
    CommentaryEvent,TurnLifecycleEvent,HarnessCustomEvent)
from cortex.plugin_support import PRIVATE_PLUGINS, PUBLIC_PLUGINS
from .dsh_provider import (
    DEFAULT_DEEPSEEK_API_KEY_FILE,
    DEFAULT_DSH_MODEL,
    configured_base_url,
    configured_key_file,
    provider,
    route_provider,
)
from .errors import TIMEOUT_CODES, classify_harness_error, is_content_refusal
from .custom_provider import (codex_route_provider, definition, ensure_direct_no_proxy,
                              resolve_credentials, upstream_model_id)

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

MARKER = re.compile(r'^\[cortex-input:([A-Za-z0-9_.:-]+)\]', re.MULTILINE)

SHARED_PYTHON_ENV = paths.resolve_python_env()
SHARED_AGENT_PATH = (
    str(paths.python_bin()),
    str(Path.home() / '.local/bin'),
    '/usr/local/sbin',
    '/usr/local/bin',
    '/usr/sbin',
    '/usr/bin',
    '/sbin',
    '/bin',
    '/snap/bin',
)
_SYSTEMD_LEAK_KEYS = frozenset({
    'INVOCATION_ID',
    'JOURNAL_STREAM',
    'SYSTEMD_EXEC_PID',
    'MEMORY_PRESSURE_WATCH',
    'MEMORY_PRESSURE_WRITE',
    'CORTEX_TOOLS_CGROUP',
    'CORTEX_WORKER_PID',
    'CORTEX_USER_BASH_ENV',
    'CORTEX_TOOL_BASHENV',
    'CORTEX_TOOL_SHELL',
    'CORTEX_EXTERNAL_MEMORY_SUPERVISOR',
})
def _host_paths(key):
    return {item.rstrip('/') for item in os.environ.get(key, '').split(os.pathsep) if item}


def _is_internal_pythonpath(value):
    return value.rstrip('/') in {str(paths.CORTEX_SRC_ROOT), *_host_paths('CORTEX_INTERNAL_PYTHONPATH')}


def _is_retired_venv(value: str) -> bool:
    return value.rstrip('/') in _host_paths('CORTEX_RETIRED_ENV_PREFIXES')


def _is_retired_bin(entry: str) -> bool:
    norm = entry.strip().rstrip('/')
    if not norm.endswith('/bin'):
        return False
    return _is_retired_venv(norm[:-4])


def load_env_value(path, name: str):
    """Read one guarded environment value without logging or persisting it."""
    from cortex.configuration import credentials
    value = credentials(path).get(name)
    return str(value).strip() or None if value is not None else None


def route_backend(session) -> str:
    cfg = session.config
    return str(cfg.get('preferred_harness') or session.harness or '')


PROVIDER_NATIVE_HARNESSES = frozenset({'agy', 'codex', 'opencode'})


def native_key(backend, cfg):
    """Separate native identities where the adapter cannot override a resumed route."""
    if backend == 'dsh':
        provider_name = route_provider(cfg)
        route = cfg.get('harnesses', {}).get('dsh', {})
        model = cfg.get('model') or (route.get('model') if isinstance(route, dict) else None) or DEFAULT_DSH_MODEL
        return f'dsh:{provider_name}:{upstream_model_id(model, provider_name)}'
    if backend == 'agy' and cfg.get('agy_account_id') not in (None, '', 'primary'):
        return 'agy@acct:' + cfg['agy_account_id']
    provider_name = cfg.get('provider') if backend in PROVIDER_NATIVE_HARNESSES else None
    return backend + (':' + provider_name if provider_name else '')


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


def _control_plane_environment(key):
    key = key.upper()
    return (key.startswith(('CORTEX_ADMIN_', 'CORTEX_SERVICE_')) or
            key.startswith(('SLACK_', 'QQ_', 'ONEBOT_')) and
            any(marker in key for marker in ('TOKEN', 'SECRET', 'PASSWORD', 'KEY', 'CREDENTIAL')))


def clean_persisted_environment(raw_env: dict | os._Environ, *, drop_default_path: bool = False) -> dict[str, str]:
    """Strip task tokens, systemd unit leaks, and retired control-plane venv snapshots."""
    cleaned: dict[str, str] = {}
    for raw_k, raw_v in raw_env.items():
        key = str(raw_k)
        val = str(raw_v)
        if _control_plane_environment(key) or key.startswith(('STATION_', 'QQ_AGENT_')) or key == 'CORTEX_TASK_TOKEN' or key in _SYSTEMD_LEAK_KEYS:
            continue
        if key == 'VIRTUAL_ENV' and _is_retired_venv(val):
            continue
        if key == 'BASH_ENV' and val.endswith('/cortex-tool-bashenv.sh'):
            continue
        if key == 'SHELL' and val.endswith('/cortex-tool-shell'):
            continue
        if key == 'PYTHONPATH':
            kept = [p for p in val.split(':') if p and not _is_internal_pythonpath(p)]
            if not kept:
                continue
            val = ':'.join(kept)
        elif key == 'PATH':
            parts = [p for p in val.split(':') if p and not _is_retired_bin(p)]
            if drop_default_path and set(parts).issubset(set(SHARED_AGENT_PATH)):
                continue
            if not parts:
                continue
            val = ':'.join(parts)
        cleaned[key] = val
    return cleaned


def environment(session, *, shared_python_env: Path | None = SHARED_PYTHON_ENV):
    base_env = clean_persisted_environment(os.environ)
    session_env = clean_persisted_environment(session.config.get('environment', {}))
    # A task lease is delivered in the current turn's context / TaskTools, not
    # frozen into a native process that deliberately survives later turns.
    # Never extend a previous lease or leave its token in later shell children.
    env = {**base_env, **session_env}
    env.pop('CORTEX_TASK_TOKEN', None)
    if session.config.get('codex_home'):
        env['CODEX_HOME'] = str(session.config['codex_home'])

    custom_venv = session_env.get('VIRTUAL_ENV', '').strip()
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
    public = bool(session.config.get('public'))
    env['CORTEX_PUBLIC_SESSION'] = '1' if public else '0'
    env['CORTEX_SEMI_PUBLIC_SESSION'] = '1' if session.config.get('semi_public') else '0'
    env.pop('CORTEX_PLUGIN_WORKSPACE', None)
    env.pop("CORTEX_PUBLISHED_INGRESS", None)
    existing_path = [p for p in env.get('PATH', '').split(':') if p and p not in (PUBLIC_PLUGINS, PRIVATE_PLUGINS)]
    if session.config.get('codex_permission_profile') and public:
        plugin_paths = []  # Native sandbox uses the task MCP, never host launch paths.
    else:
        plugin_paths = [PUBLIC_PLUGINS] if public else [PRIVATE_PLUGINS, PUBLIC_PLUGINS]
    # Retain the designated shared interpreter as the first PATH entry.
    env['PATH'] = ':'.join(existing_path[:1] + plugin_paths + existing_path[1:])
    tools_cg = os.environ.get('CORTEX_TOOLS_CGROUP', '').strip()
    if tools_cg and (Path(tools_cg) / 'cgroup.procs').exists():
        bashenv_raw = os.environ.get('CORTEX_TOOL_BASHENV', '').strip()
        shell_raw = os.environ.get('CORTEX_TOOL_SHELL', '').strip()
        bashenv_path = Path(bashenv_raw) if bashenv_raw else (Path(__file__).resolve().parents[2] / 'bin' / 'cortex-tool-bashenv.sh')
        shell_path = Path(shell_raw) if shell_raw else (Path(__file__).resolve().parents[2] / 'bin' / 'cortex-tool-shell')
        if bashenv_path.is_file() and shell_path.is_file():
            env['CORTEX_TOOLS_CGROUP'] = tools_cg
            env['CORTEX_WORKER_PID'] = str(os.getpid())
            existing_bashenv = env.get('BASH_ENV', '').strip()
            if existing_bashenv and existing_bashenv != str(bashenv_path):
                env['CORTEX_USER_BASH_ENV'] = existing_bashenv
            env['BASH_ENV'] = str(bashenv_path)
            env['SHELL'] = str(shell_path)
    return _with_provider_credentials(session, env)


def item_text(item: InputItem, *, native_images=False,image_uris=False,image_tools=False,
              tool_prefix='cortex_task'):
    from cortex.prompt_envelope import quote_message_anchors

    actor = ' '.join((item.actor or 'unknown').splitlines())
    header = f'[cortex-input:{item.item_id}] source={item.kind} actor={actor}'
    if item.mode == 'passive':
        header += ' delivery=passive'
        header += f" buffered_at={item.source_context.get('buffered_at', 'unknown')}"
        if item.source_context.get('coalesce_key'):
            header += f" coalesce_key={json.dumps(item.source_context['coalesce_key'], ensure_ascii=False)}"
    role = item.source_context.get('actor_role')
    owner = item.source_context.get('owner_user_id')
    if item.kind == 'user' and role in ('owner', 'collaborator') and isinstance(owner, str) and owner.isalnum():
        header += f' actor_role={role} owner_user_id={owner}'
    if item.kind == 'c2c':
        from cortex.slack_identity import C2C_PROVENANCES
        provenance = item.source_context.get('c2c_provenance')
        if provenance in C2C_PROVENANCES:
            header += f' c2c_provenance={provenance}'
            if isinstance(owner, str) and owner.isalnum():
                header += f' owner_user_id={owner}'
            caller_service = item.source_context.get('caller_service')
            if isinstance(caller_service, str) and caller_service:
                header += f' caller_service={json.dumps(caller_service, ensure_ascii=False)}'
    text = [header]
    if item.mode == 'passive':
        text.append('[Buffered context from before this wake. The following non-passive input triggers the current turn.]')
    for part in item.parts:
        if part.kind in {'text', 'markdown'}:
            text.append(quote_message_anchors(part.text or ''))
        elif part.kind == 'image':
            if not native_images:
                if image_tools:
                    text.append(f'Input image: use {tool_prefix}.input_images and {tool_prefix}.view_image to inspect the actual image. No file path or URL decoding is needed.')
                elif image_uris:
                    text.append(f'Image supplied at local file URI {Path(part.path).absolute().as_uri()!r}. Use a visual tool to inspect it; preserve URI escaping.')
                else:text.append(f'Image supplied at local path {part.path!r}. Use a visual tool to inspect it.')
        elif part.kind == 'audio':
            raise CortexError('audio_not_prepared', 'Native transcription must finish before prompt submission.', category='input')
        else:
            text.append(f'Attached local file: {part.path!r}' + (f' ({part.name})' if part.name else ''))
    if hint := item.source_context.get('_context_tail_hint'):
        text.append(hint)
    return '\n'.join(text)


NATIVE_INPUT_IMAGE_GUIDANCE = (
    'For attached input images (or historical images fetched via GET /cortex/v1/media), use cortex_task.input_images and cortex_task.view_image(image_index=...) (re-call input_images after GET /cortex/v1/media to get the new index, or open the returned file path directly with read_file). '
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
    text = (f'For attached input images (or historical images fetched via GET /cortex/v1/media), use {tool_prefix}.input_images and {tool_prefix}.view_image(image_index=...) '
            f'(re-call input_images after GET /cortex/v1/media to get the new index).')
    if file_read_image:
        text += ' The returned image is also readable from its local path with read_file.'
    return text


def public_qq_input_image_guidance(tool_prefix):
    return f'For attached input images use {tool_prefix}.input_images and {tool_prefix}.view_image(image_index=...).'


def public_qq_task_api(api_url: str, *, tool_prefix='cortex_task', shell_token: str | None = None,
                       has_input_images: bool = False, context_controls=False) -> str:
    from cortex.context_rebuild.control import CONTEXT_GUIDANCE

    transport = (f'Use {tool_prefix}.request(method, path, body); current task identity is automatic.'
                 if shell_token is None else f'Use the current task header X-Cortex-Task: {shell_token}')
    image = (f'; to view an image directly use {tool_prefix}.view_image(reference="<msg_id>:<idx>")'
             if shell_token is None else '')
    help_lookup = (f'{tool_prefix}.help(topic) or ' if shell_token is None else '')
    return '\n'.join((
        '[Cortex task API]',
        f'Base URL: {api_url}. {transport}',
        'GET /cortex/v1/history?limit=15 (query/human_only to locate; message_id for full detail).',
        f'GET /cortex/v1/media?reference=<msg_id>:<idx>{image}.',
        'POST /cortex/v1/send: {request_key,parts:[{kind:"text",text}|{kind:"file",path}],mode:"display"}; omit target for this chat. Check status_url for delivery.',
        'POST /cortex/v1/operation: {operation:"reaction",payload:{message_id,emoji_id}} or {operation:"reply.finish",payload:{message?,image_paths?,reaction?,silent?}}. Ordinary final replies are automatic.',
        (f'Read-only help: {help_lookup}GET /cortex/v1/help?topic=overview. '
         'Plugins: .cortex/plugins/INDEX.md. Other operations: GET /cortex/v1/docs only when needed.'),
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
        image_line = ('To inspect historical message media referenced as [image: <msg_id>:<idx>], call GET /cortex/v1/media?reference=<msg_id>:<idx> first '
                      f'(then use {prefix}.input_images + {prefix}.view_image'
                      + (' or open the returned local path with read_file)' if file_read_image else ')')
                      + '; do not assume an unreferenced message contains an image. ')
    text = ('[Cortex task API]\nBase URL: ' + api_url + '\n'
        f'Use {prefix}.request(method="GET", path="/cortex/v1/docs") first when using platform-specific POST /cortex/v1/operation schemas; for QQ message IDs/timestamps or older chat history use GET /cortex/v1/history?limit=15 (query/human_only to locate; message_id for full detail). '
        'For channel/group event subscriptions, see GET /cortex/v1/docs and use GET/POST /cortex/v1/subscriptions or GET/PUT/DELETE /cortex/v1/subscriptions/{id}. '
        'Pass request JSON directly as body. Current task identity is supplied automatically; no token, shell, curl or BypassSandbox is needed.\n'
        f'Read-only live help: {prefix}.help(topic), or GET /cortex/v1/help?topic=overview.\n'
        'For an installed service Skill use {prefix}.plugin(command="cortex-<name>", args=["--help"]) to discover its CLI, then call it with the normal argument list. The host attaches the current task identity and keeps files inside this workspace. Existing published_service callers continue to work. '
        'Session memory budget starts at 1 GiB (default/1g; shared pool 8 GiB): plan quota by workload before high-memory steps to avoid cgroup OOM kills, or downscale for light tasks. '
        'Tiers: light/512m (512 MiB), default/1g (1 GiB), medium/2g (2 GiB), heavy/4g (4 GiB), max/6g (6 GiB). '
        'Use azimuthctl memory status [--session <child_session_id>], azimuthctl memory request <tier_or_size> [--session <child_session_id>] --reason "...", azimuthctl memory release [--session <child_session_id>] (or {prefix}.request POST /cortex/v1/memory with {"tier":"4g","reason":"...","session_id":"optional"} / {"action":"release"}), and release back to 1g when heavy work completes. '
        'For detached background units, long GPU jobs, or child threads, arm durable post-turn wakeups via azimuthctl watch unit/child/timer (or {prefix}.request POST/GET/DELETE /cortex/v1/wakeups) and finish the current Turn immediately instead of blocking on long waits inside a Turn. '
        'For repeated demand on the same active task, a periodic timer requires an interval of at least 180 seconds, 2–12 fires, and exactly one authorized child or unit binding. It retires at completion; cancel on topic change. Do not poll by default. '
        + image_line +
        'HTTP and tool errors are results to inspect while continuing the user request. '
        'Final text is automatically delivered. To actively compress a QQ reply or message (text, images, or mixed text+images) into a merged-forward card, use POST /cortex/v1/operation reply.finish/observation.finish with forward=true or forward_parts (optional forward_meta={source?,summary?,prompt?,news?}) to own the final reply, or POST /cortex/v1/send with qq_forward=true (optional qq_forward_meta). Use the current docs for optional presentation or reactions; retired QQ send_final/report_progress/add_reaction tools are not present. '
        'Accepted (202) is not delivered; query the returned status_url until confirmed. '
        'These tools preserve the current task permissions and do not add action authority.\n')
    if context_controls:
        from cortex.context_rebuild.control import CONTEXT_GUIDANCE, SLACK_TOPIC_GUIDANCE
        text += CONTEXT_GUIDANCE + (' ' + SLACK_TOPIC_GUIDANCE if slack_topic_guidance else '') + '\n'
    return text.replace('{prefix}', prefix)


def prompt_for(items, context='',*,image_uris=False,image_tools=False,tool_prefix='cortex_task',
               native_images=False):
    return '\n\n'.join(([context] if context else []) + [item_text(item,native_images=native_images,
                                                             image_uris=image_uris,image_tools=image_tools,
                                                             tool_prefix=tool_prefix) for item in items])


def render_user_context(session, *, task_mcp: bool, has_input_images: bool = False,
                        tool_prefix: str = 'cortex_task', file_read_image: bool = True) -> str:
    """Render user-role context blocks from structured prompt_plan (or raw context)."""
    cfg = session.config
    raw_plan = cfg.get('prompt_plan')
    target_variant = 'native-tools' if task_mcp else 'shell'
    if isinstance(raw_plan, dict) and isinstance(raw_plan.get('blocks'), list):
        from cortex.prompts import PromptPlan
        raw_plan = PromptPlan.from_dict(raw_plan)
    if hasattr(raw_plan, 'render_context'):
        return raw_plan.render_context(task_api_variant=target_variant, has_input_images=has_input_images,
                                       continuation=bool(cfg.get('prompt_static_seen')),
                                       seen=cfg.get('prompt_static_seen'),
                                       tool_prefix=tool_prefix, file_read_image=file_read_image)
    context_text = str(cfg.get('context') or '')
    if task_mcp and '[Cortex task API]' in context_text:
        from cortex.context_rebuild.control import context_controls
        api_url = cfg.get('native_http_context', {}).get('api_url', 'http://127.0.0.1:18184')
        context_text = context_text.rsplit('[Cortex task API]', 1)[0] + native_task_api(
            api_url, has_input_images=has_input_images, tool_prefix=tool_prefix,
            file_read_image=file_read_image, public_qq=session.target.platform == 'qq' and bool(cfg.get('public')),
            context_controls=context_controls(session), slack_topic_guidance=session.target.platform == 'slack')
    return context_text


def resolve_agy_guidance(session, *, system_prompt_applied: bool, task_mcp: bool, has_input_images: bool = False,
                         tool_prefix: str = 'cortex_task', file_read_image: bool = True) -> str:
    """Prepend Cortex's current-turn envelope; never put it in native system state."""
    cfg = session.config
    if cfg.get('internal_reuse_gate'):
        return ''
    context_text = render_user_context(session, task_mcp=task_mcp, has_input_images=has_input_images,
                                       tool_prefix=tool_prefix, file_read_image=file_read_image)
    turn = cfg.get('turn_instructions') or cfg.get('public_controller_context_text') or ''
    static = '' if system_prompt_applied else static_system_prompt(session)
    reuse = ''
    if not (cfg.get('public') or cfg.get('semi_public')):
        context_text = re.sub(r'(?m)^线程内工具复用观察与沉淀要求：\n(?:- [^\n]*\n)+', '', context_text)
        reuse = ('工具复用：优先复用已有工具。临时脚本复用候选由运行时记账；'
                 '需要固化时按工作线程分工处理，不为沉淀而延迟正常回复。')
    wait = (
        'AGY 原生命令等待：run_command 返回原生后台任务 ID 后，普通非交互命令等完成通知，'
        '不连续调用 manage_task(status) 或读任务日志来等结果。若没有其他独立工作，'
        f'用 {NO_REPLY} 暂交还原生执行权；Cortex 保持当前回合等待通知，在通知后继续并正常交付结果。'
        '这不是取消任务，也不需要为原生命令再设唤醒。交互输入、取消及异常排查时可按需管理任务。'
    )
    if not cfg.get('public'):
        wait += ' 已托管的长作业或子线程则使用各自已有的结束唤醒（例如 azimuthctl watch unit/child），不要把它当成原生命令等待。'
    return '\n\n'.join(filter(None, (static, turn, context_text, reuse, wait)))


def static_system_prompt(session) -> str:
    return '\n\n'.join(str(session.config[k]) for k in ('base_instructions', 'developer_instructions')
                       if session.config.get(k))


async def prepare_audio(session, items, transcriber=None, *, emit=None):
    """Use AGY's own recognizer for AGY messages, never an external ASR by default."""
    if not any(p.kind == 'audio' for item in items for p in item.parts):
        return items
    if transcriber is None:raise CortexError('audio_not_prepared',category='input')
    result = []
    for item in items:
        parts = []
        audio_index = 0
        prepared_indices={entry['part_index'] for entry in item.source_context.get('prepared_audio',[])}
        for part_index,part in enumerate(item.parts):
            if part_index in prepared_indices:continue
            if part.kind == 'audio':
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
                recorder=getattr(transcriber,'record',None)
                if recorder:recorder(session,item.item_id,audio_index,part.path,text)
                audio_index += 1
                parts.append(Part('text', text='Audio transcript:\n' + text))
            else:
                parts.append(part)
        result.append(replace(item, parts=tuple(parts)))
    return tuple(result)


class Consumption:
    def __init__(self):
        self.pending = set()
        self.consumed = set()
        self.emit = None
        self.native_session_id = None
        self.side_effects = False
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

    async def run(self, session, box, emit):
        active = getattr(self, 'run_task', None)
        if active is not None and not active.done():
            raise CortexError('concurrent_turn', category='harness')
        self.control_turn_id = box.turn_id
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
        from cortex.contracts import InterruptResult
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
        from cortex.prompts import PromptPlan
        from cortex.prompt_receipts import scope_for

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
            import json
            import sqlite3
            try:
                conn = sqlite3.connect(f'file:{core_db}?mode=ro', uri=True, timeout=5.0)
                try:
                    row = conn.execute('SELECT data FROM sessions WHERE session_id=?', (session.session_id,)).fetchone()
                    if (allow_qq_forward and session.target.platform == 'qq' and not session.target.thread
                            and session.config.get('qq_thread_mode') == 'coordinator'
                            and not session.config.get('public') and not session.config.get('ephemeral')):
                        # A process card is already the user-facing answer,
                        # but only after actual readback, and never for later steers.
                        sent = conn.execute("""SELECT 1 FROM deliveries d
                            WHERE d.source_session=? AND d.mode='display' AND d.state='delivered'
                              AND json_extract(d.request,'$.source_turn_id')=?
                              AND json_extract(d.request,'$.qq_forward')=1
                              AND json_extract(d.target,'$.platform')='qq'
                              AND json_extract(d.target,'$.channel')=?
                              AND json_extract(d.target,'$.thread') IS NULL
                              AND NOT EXISTS(SELECT 1 FROM inbox i WHERE i.session_id=d.source_session
                                AND i.turn_id=? AND i.kind='user' AND i.created > d.created)
                            LIMIT 1""", (session.session_id, turn_id, session.target.channel, turn_id)).fetchone()
                        if sent:
                            return True, True
                finally:
                    conn.close()
                if row and row[0]:
                    cfg = (json.loads(row[0]) or {}).get('config') or {}
                    if cfg.get('explicit_final_turn_id') == turn_id:
                        return True, bool(cfg.get('explicit_final_silent'))
            except Exception:
                pass
        return False, False

    def result(self, text, native_session_id, *, patch='', source='codex'):
        from cortex.contracts import TurnResult
        session = getattr(self, '_turn_session', None) or getattr(self, 'session', None) or getattr(self, '_session', None)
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
                from cortex.prompt_receipts import RECEIPT
                data[RECEIPT] = receipt
                self.prompt_static_receipt = None
            await self.emit(HarnessEvent('consumed', item_ids=tuple(sorted(new)), native_session_id=self.native_session_id, data=data))

    async def progress(self, text='', **data):
        phase=data.get('phase')
        common={'text':text,'native_session_id':self.native_session_id,'data':data}
        if phase=='tool' or data.get('item_type'):
            from .tool_activity import tool_activity_event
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
        from .capacity import NativeTurnError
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
        received_refusal = (failure.cooldown_eligible and (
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


def task_mcp_args(context):
    """Use the isolated source launcher if available, otherwise the installed module."""
    source = Path(__file__).resolve().parents[2] / 'bin' / 'cortex-task-mcp.py'
    if not source.is_file() and (client := context.get('client')):
        source = Path(client).with_name('cortex-task-mcp.py')
    launcher = [str(source)] if source.is_file() else ['-m', 'cortex.task_mcp']
    return ['-I', '-B', *launcher, '--database', str(context['database']),
            '--session', str(context['session_id']), '--api-url', str(context['api_url'])]
