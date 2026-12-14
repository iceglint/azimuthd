"""Shared permission-aware command help for IM Surfaces."""
from azimuthd.core.plugin_registry import call


def access(session, actor, *, store=None, group_controls=False):
    cfg, target = session.config, session.target
    group = group_controls
    shared = bool(cfg.get('public') or cfg.get('semi_public'))
    public = bool(cfg.get('public'))
    owners = cfg.get('_surface_control_owners', ()) if group else (cfg.get('owner_user_id'),)
    owner = bool(actor and actor in owners)
    # Unknown or mixed speakers get only the intersection of IM permissions.
    switch = bool(actor and not public and (owner or (group and not shared)))
    stop = bool(actor and not public and (not group and not shared or owner or group and not shared))
    if public and not group and actor and not owner and store is not None and target.thread:
        starter = store.db.execute(
            "SELECT actor FROM inbox WHERE session_id=? AND kind='user' ORDER BY created,rowid LIMIT 1",
            (session.session_id,),
        ).fetchone()
        stop = bool(starter and starter[0] == actor)
    return {
        'scope': 'public' if public else 'semi_public' if shared else 'private',
        'owner': owner, 'model_list': not group or bool(cfg.get('model_list_enabled', True)),
        'switch': switch, 'stop': stop,
        'calibrate': call(cfg, 'calibration_allowed', cfg, target, actor, default=False),
    }


def commands(session, rights, *, group_controls=False):
    group = group_controls
    scope = rights['scope']
    rows = [
        ('!help [主题]' + (' / !h / /help' if group else ' / !h'), '查看帮助；也支持全角 ！'),
        ('!m' + (' / /model' if group else ' / !model'), '查看当前模型'),
    ]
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
    if not group and scope == 'private' and rights['owner']:
        rows.extend([('!login', '查看登录状态或配置共享模型账号'),
                     ('!goal [start <目标>|status|pause]', '在独立线程中管理持续目标')])
    return [{'syntax': syntax, 'description': description} for syntax, description in rows]
