"""Read-only, audience-filtered capabilities for IM controls and task clients."""
import asyncio
from pathlib import Path

from .plugin_registry import call
from .contracts import CortexError, TASK_HELP_TOPICS as TOPICS
from .model_selection import (
    CLAUDE_MODEL_NAME, MODEL_NAME, SUPPORTED_HARNESSES, baseline, channel_base,
    default_choice, dialogue_choice, gemini_api_hint, is_direct_claude_choice, is_direct_dsh_choice,
    model_matches, model_shorthands, read_catalog, restricted_model_scope,
)
from cortex_harness.dsh_provider import DEFAULT_DSH_PROVIDER

_ALIASES = {'model': 'models', 'command': 'commands', 'integration': 'integrate'}


def topic_name(value):
    name = (value or 'overview').strip().lower() or 'overview'
    return _ALIASES.get(name, name)


def access(session, actor, *, store=None):
    from .platform_registry import behavior
    cfg = session.config
    shared = bool(cfg.get('public') or cfg.get('semi_public'))
    default = {'scope': 'public' if cfg.get('public') else 'semi_public' if shared else 'private',
               'owner': bool(actor and actor == cfg.get('owner_user_id')),
               'model_list': True, 'switch': False, 'stop': False, 'calibrate': False}
    return behavior(session.target.platform, 'help_access', session, actor, store=store, default=default)


def _commands(session, rights):
    from .platform_registry import behavior
    return behavior(session.target.platform, 'help_commands', session, rights, default=[])


def _audience(cfg, channel, actor, shared):
    overlay, announce, available = call(cfg, 'audience', cfg, channel, actor, default=({}, False, False))
    def default_value(axis):
        rules = overlay.get(axis, ())
        return next((rule.get('value') for rule in rules
                     if isinstance(rule, dict) and rule.get('when') == 'default'), None) if isinstance(rules, list) else None

    # Saved calibration is a set of axes rather than product persona labels.
    mode = ({'none': 'outcome', 'plain_why': 'explainer', 'technical_detail': 'developer'}
            .get(default_value('explanation_intent')))
    if default_value('error_framing') == 'action_only' and mode != 'developer':
        mode = 'delegator' if default_value('technical_foundation') == 'high' else 'outcome'
    if mode not in ('outcome', 'explainer', 'developer', 'delegator'):
        mode = 'uncalibrated'
    guidance = {
        'outcome': 'Lead with results and examples in plain language; no internal terminology or script names.',
        'explainer': 'Use plain language; give one practical reason; no internal terminology or script names.',
        'developer': 'Give precise commands and extension hooks when requested and allowed.',
        'delegator': 'Give the exact next action and relevant commands when allowed.',
        'uncalibrated': 'Use plain language; mention optional calibration only when available.',
    }[mode]
    if shared:
        guidance += ' Do not reveal internal tools, paths or configuration.'
    return {'mode': mode, 'calibrated': bool(overlay), 'guidance': guidance,
            'announce_tool_reuse': announce}, available


def _identity(route, shared):
    harness = route.get('backend')
    model = route.get('model')
    pattern = CLAUDE_MODEL_NAME if harness == 'claude' else MODEL_NAME
    if harness not in SUPPORTED_HARNESSES or not isinstance(model, str) or not pattern.fullmatch(model):
        model = None
    if shared and (harness == 'opencode' or route.get('provider') not in (None, DEFAULT_DSH_PROVIDER)
                   or route.get('custom_provider') or route.get('upstream_model') or (model and '/' in model)):
        model = None
    return {'harness': harness if harness in SUPPORTED_HARNESSES else None, 'model': model}


def shared_catalog_entry(name, route):
    """Only project canonical IDs from routes that are visible on shared IM."""
    identity = _identity(route, True)
    model = identity['model']
    canonical = f'claude/{model}' if identity['harness'] == 'claude' else model
    return bool(model and name == canonical and not route.get('catalog_static_fallback'))


def _workspace_tools(session):
    # List visible entry names, never read and return arbitrary card contents.
    from .plugins.projection import directory
    workspace = Path(session.workspace)
    try:
        plugins = [item.stem for item in directory(workspace).glob('*.md')
                   if item.name != 'INDEX.md' and not item.is_symlink() and item.is_file()
                   and MODEL_NAME.fullmatch(item.stem)]
    except (OSError, ValueError):
        plugins = []
    def executables():
        root = workspace.resolve()
        for item in sorted((root / 'bin').iterdir()):
            if (item.resolve().is_relative_to(root) and item.is_file()
                    and item.stat().st_mode & 0o111 and MODEL_NAME.fullmatch(item.name)):
                yield item.name
    try:
        scripts = list(executables())
    except (OSError, RuntimeError):
        scripts = []
    return {'plugins': sorted(plugins), 'scripts': scripts}


_INTEGRATION = (
    '习惯与口径：用 !calibrate（如已开放），或在对话中明确规则和适用条件。',
    '个人脚本／高频流程：发脚本路径、接口说明或口述步骤；经你授权，可封装成当前工作区 bin/ 工具并实测。',
    '外部工具／定时／事件：可选 Scoped Plugin（.cortex/plugins/）、MCP Server、自定义 Provider、事件订阅或 azimuthctl watch。'
    'Dreaming 可用 azimuthctl dream init --preset starter --output dreaming.json 建模板，'
    '再用 azimuthctl dream run --config dreaming.json session-digest --dry-run 预览；先验证，再按授权启用。'
    '自部署：按使用对象选择个人工作台、协作轻聊、记忆社群、同类服务或前后台双层模板。'
    '用 azimuthctl doctor 和 azimuthctl up 查看进程、平台、交付三个状态；群里收到 !help 回执后再试普通任务。'
    '可直接说“把本频道运行图标改成 rocket，卡片缩短到 120 字”来调整已授权的热配置；'
    'Agent 用 policy schema/explain/patch 和 inspect target 核实应用，也可按历史版本 rollback。'
    'Azimuthd 管理多 IM 的持久工作流；只需调用模型 API 时，优先使用 OpenCode、Claude Code、Codex CLI 或 DSH。',
    '仅在个人电脑上的文件／软件：这里不能直接读取。可给你一段复制到本机 AI 的任务：'
    '「仅以只读方式检查我指定的文件或软件，不修改、不上传、不读取凭据；输出可共享的摘要，交还我确认。」',
)
_BASIC = '在聊天里发文字、语音或文件，交办任务并在这里收结果；功能以本会话开放范围为准。'


async def snapshot(store, session, *, actor=None, topic='overview', catalog_reader=None):
    topic = topic_name(topic)
    if topic not in TOPICS:
        return {'topic': None, 'topics': list(TOPICS)}
    target, cfg = session.target, session.config
    rights = access(session, actor, store=store)
    shared = rights['scope'] != 'private' or restricted_model_scope(session)
    data = {'topic': topic, 'platform': target.platform, 'scope': rights['scope']}
    from .platform_registry import behavior
    conversation = behavior(target.platform, 'help_conversation', session)
    if conversation:
        data['conversation'] = conversation
    audience, prefs_ready = await asyncio.to_thread(_audience, cfg, target.channel, actor, shared)
    data['presentation'] = audience
    try:
        default = default_choice(store, channel_base(store, session, target), target)
    except (CortexError, KeyError, ValueError):
        default = cfg.get('inherited_model_choice') or baseline(session)
    current = dialogue_choice(store, session) or baseline(session)
    if topic in ('overview', 'models'):
        data.update(current=_identity(current, shared), default=_identity(default, shared))
    if topic in ('overview', 'commands'):
        data['commands'] = _commands(session, rights)
    if topic == 'overview':
        data['use'] = _BASIC if shared else _BASIC + ' 可逐步把常用工作沉淀成自己的流程。'
        data['calibration'] = ('calibrated' if audience['calibrated'] else 'available') if (
            rights['calibrate'] and prefs_ready) else 'unavailable'
        if not shared:
            from .voice.config import resolve_voice
            try:
                voice = resolve_voice(cfg)
                voice_status = ('disabled' if voice.provider == 'disabled' else
                                'local_model_missing' if voice.provider == 'local-whisper' and not voice.model_path.is_dir()
                                else 'configured' if voice.provider != 'auto' else 'auto')
            except (OSError, ValueError, TypeError):
                voice_status = 'unavailable'
            data['instance'] = {'voice': voice_status, 'dreaming': bool(cfg.get('dreaming_config')),
                                'custom_provider': bool(cfg.get('custom_providers')),
                                'configured_harnesses': sorted(set(SUPPORTED_HARNESSES)
                                                                & (set(cfg.get('harnesses', {})) | {session.harness}))}
    elif topic == 'commands':
        data['continuation'] = behavior(target.platform, 'help_continuation', session,
                                        default='Reply in the current conversation to continue.')
    elif topic == 'integrate':
        if shared:
            data['use'] = _BASIC
        else:
            data['tiers'] = [{'tier': i, 'guidance': text} for i, text in enumerate(_INTEGRATION)]
            data['workspace_tools'] = _workspace_tools(session)
            data['passive_c2c'] = 'FYI 用 azimuthctl send --mode c2c --wake next_turn，可配 --coalesce-key topic、--display/--no-display；仅纯 Owner 链发往已有私域 Owner 会话，下一次真实唤醒时读取。'
            data['presentation']['guidance'] += ' Explain the relevant tiers with concrete hooks and the first authorized verification step.'
    elif topic == 'models':
        if not rights['model_list']:
            data.update(catalog='disabled', models=[])
            return data
        try:
            pool, notes = await read_catalog(session, catalog_reader, store=store)
        except Exception:
            data.update(catalog='unavailable', models=[])
            return data
        visible = {name: route for name, route in pool.items() if isinstance(name, str)
                   and CLAUDE_MODEL_NAME.fullmatch(name) and not route.get('catalog_static_fallback')
                   and (shared_catalog_entry(name, route) if shared else _identity(route, False)['model'])}
        # Shared outputs must not vary with undisclosed rows or diagnostics.
        # Private aliases still need to resolve in the full pool.
        aliases = {} if shared else model_shorthands(pool)
        items = []
        for name, route in visible.items():
            item = _identity(route, shared)
            harness, model = item['harness'], item['model']
            item['aliases'] = aliases.get(name, [])
            if rights['switch']:
                token = model if harness == 'claude' else name
                selector = name if harness == 'opencode' else f'{harness}/{token}'
                if shared:
                    # The qualified exact ID in the shared view has precedence
                    # over case-insensitive matches in the write selector.
                    exact = True
                else:
                    candidates = {k: v for k, v in pool.items() if v.get('backend') == harness}
                    exact = (model_matches(token, candidates) == [name] or is_direct_claude_choice(selector)
                             or (is_direct_dsh_choice(selector) and not route.get('provider')))
                    api_alias = next((alias for alias in item['aliases'] if alias.startswith('api/')), None)
                    if api_alias:
                        selector, exact = api_alias, True
                # Both adapters must accept the token; reserved words aren't aliases.
                if exact and MODEL_NAME.fullmatch(selector):
                    item['switch_command'] = f'!m {selector}'
            items.append(item)
        data.update(catalog=('partial' if items and notes and not shared else 'available' if items else 'unavailable'),
                    models=items, ready_harnesses=sorted({item['harness'] for item in items}),
                    catalog_command='!m list')
        hint = gemini_api_hint({item['model']: item['aliases'] for item in items})
        if hint:
            data['gemini_api_hint'] = hint
    return data


def render(data, *, full_catalog=False):
    topic = data['topic']
    if topic is None:
        return '帮助主题：' + ' / '.join('!help ' + name for name in data['topics'])
    lines = ['Azimuthd 帮助 · ' + {'overview': '速览', 'commands': '命令速查', 'models': '模型', 'integrate': '融入你的流程'}[topic]]
    if data.get('use'):
        lines.append(data['use'])
    if 'current' in data:
        def label(route):
            return ' / '.join(v for v in (route['harness'], route['model']) if v) or '原生默认'
        lines.append('当前：' + label(data['current']) + '；频道默认：' + label(data['default']))
    if topic == 'overview':
        if 'instance' in data:
            instance = data['instance']
            voice = {'auto': '自动选择', 'configured': '已配置', 'disabled': '关闭',
                     'unavailable': '不可用', 'local_model_missing': '缺本地模型'}[instance['voice']]
            lines.append(f"语音转写：{voice}；Dreaming：{'已配置' if instance['dreaming'] else '未配置'}。")
        state = data['calibration']
        if state != 'unavailable':
            lines.append('你的表达偏好：' + ('已校准' if state == 'calibrated' else '尚未校准，可用 !calibrate') + '。')
        lines.append('!help commands 命令速查 · !help models 查模型 · !help integrate 看接入')
    elif topic == 'commands':
        for row in data['commands']:
            cmd = row['syntax']
            lines.append(f"{cmd}：{row['description']}")
        lines.append(data['continuation'] + '。')
    elif topic == 'models':
        if data['catalog'] != 'available':
            lines.append({'disabled': '本群未开放模型目录。', 'unavailable': '目录暂不可用（可能未登录或服务未就绪）。',
                          'partial': '部分后端目录未就绪；能否运行仍取决于后端账号状态。'}[data['catalog']])
        models = data['models']
        if not full_catalog:
            # Model help is a compact view; preserve the full directory for
            # explicit list and structured clients.
            examples = {}
            for model in models:
                examples.setdefault(model['harness'], model)
            if len(models) > len(examples):
                models = list(examples.values())
                lines.append(f"共 {len(data['models'])} 项；以下按执行引擎各举一例，完整目录：!m list。")
        for model in models:
            aliases = ('（简写：' + '、'.join(model['aliases']) + '）') if model['aliases'] else ''
            lines.append((model.get('switch_command') or label(model)) + aliases)
        if data.get('gemini_api_hint'):
            lines.append(data['gemini_api_hint'])
        lines.append('支持强度后缀，如 !m 6.3-astra-high / !m 6.3a-xh，以模型支持档位为准。')
    elif 'tiers' in data:
        lines.extend(f"{tier['tier']} · {tier['guidance']}" for tier in data['tiers'])
        if data.get('passive_c2c'):
            lines.append(data['passive_c2c'])
    return '\n'.join(lines)
