"""Shared permission-aware command help for IM Surfaces."""
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.grant import TurnGrant
from azimuthd.core.capabilities.plugins.plugin_registry import call
from azimuthd.core.policy.routes.route_view import configured_field_access


def native_grant(store, session, actor, *, source_ref=None):
    """Authorize a host-authenticated immediate IM actor, never a previous turn."""
    if not actor:
        return TurnGrant()
    from azimuthd.core.authority.task_authority import admit_native
    try:
        return admit_native(store, session, actor, source_ref=source_ref)
    except PermissionError:
        return TurnGrant()


def access(session, actor=None, *, store=None, group_controls=False, grant=None):
    cfg, target = session.config, session.target
    group = group_controls
    scope = configured_field_access(cfg)
    grant = grant if grant is not None else native_grant(store, session, actor)
    field = field_key(target)
    stop = grant.allows('control.stop', field)
    if not group and grant.allows('control.stop_own', field) and store is not None and target.thread:
        from azimuthd.core.edge.ports.platform_registry import behavior
        subject = grant.prompt_profile.actor
        active = store.active_turn(session.session_id)
        stop = stop or (subject.startswith(target.platform + ':') and behavior(
            target.platform, 'owns_interrupt', store, session, subject.partition(':')[2],
            active['turn_id'] if active else None, default=False))
    return {
        'scope': scope,
        'model_read': grant.allows('control.model.read', field),
        'model_list': grant.allows('control.model.read', field) and
                      (not group or bool(cfg.get('model_list_enabled', True))),
        'switch': grant.allows('control.model', field), 'stop': stop,
        'calibrate': call(cfg, 'calibration_allowed', cfg, target, actor or
                          grant.prompt_profile.actor.removeprefix(target.platform + ':'),
                          grant=grant, default=False),
        'goal': grant.allows('control.goal', field),
        'login': grant.allows('control.login', field),
        'update': grant.allows('control.update', field),
        'update_read': grant.allows('control.update.read', field),
    }


def commands(session, rights, *, group_controls=False):
    group = group_controls
    scope = rights['scope']
    rows = [
        ('!help [主题]' + (' / !h / /help' if group else ' / !h'), '查看帮助；也支持全角 ！'),
    ]
    if rights.get('model_read'):
        rows.append(('!m' + (' / /model' if group else ' / !model'), '查看当前模型'))
    if rights['model_list']:
        rows.append(('!m list', '查询本实例的模型目录'))
    if rights['switch']:
        effect = ('设定群默认，跟随群设置的对话下一轮生效；引用旧对话时仅切换该对话' if group and scope != 'public'
                  else '设定群默认' if group else '仅改变以后新建线程的默认模型')
        rows.extend([('!m <harness>/<模型ID>', effect + '；harness 支持 codex / agy / dsh / claude'),
                     ('!m reset', '恢复继承的默认模型')])
    if rights['stop']:
        rows.extend([('!interrupt', '中断当前轮'), ('!stop', '强停当前任务')])
        if group:
            rows.append(('/queue', '设置队列屏障'))
    if rights['calibrate']:
        rows.append(('!calibrate [start|status|reset|cancel]' + (' / /calibrate' if group else ''),
                     '仅调整你自己的表达偏好；不授予权限'))
    if not group and rights.get('login'):
        rows.append(('!login', '查看登录状态或配置共享模型账号'))
    if not group and rights.get('goal'):
        rows.append(('!goal [start <目标>|status|pause]', '在独立线程中管理持续目标'))
    if rights.get('update') or rights.get('update_read'):
        rows.append(('!update [status|check]' if not rights.get('update') else '!update [status|check|on|off|now]',
                     '查看更新状态或检查新版本' if not rights.get('update') else '查看或管理实例更新'))
    return [{'syntax': syntax, 'description': description} for syntax, description in rows]
