"""Provisioning and safe read-only summaries of the profile registry."""

from azimuthd.core.config_guard import check_file, require_service_user

from . import profiles
from .remote_registry import RegistryUnavailable


def initialize(setup):
    args, data = setup.args, setup.data
    pref = data / 'profile-preferences.json'
    saved = profiles.load(pref) if pref.exists() and not pref.is_symlink() else None
    team = args.team_id or (saved or {}).get('team_id') or 'local'
    owner = args.owner_user_id or (saved or {}).get('owner_user_id') or 'owner'
    prefs_cfg = {'profile_preferences_file': str(pref), 'team_id': team, 'owner_user_id': owner}
    snapshot = {'schema_version': 1, 'revision': 1, 'team_id': team, 'owner_user_id': owner,
                'profiles': {}, 'global': [], 'tags': {}, 'channels': {}}
    profiles.validate(snapshot)
    setup.config.update(prefs_cfg)
    setup.identity.update(prefs_cfg)
    setup.results['profile_preferences_file'] = str(pref)
    if not saved:
        setup.extra_created.append(pref)

    def preflight():
        if pref.exists() or pref.is_symlink():
            check_file(pref, require_service_user(data))
            profiles.load(pref, prefs_cfg)

    def activate():
        profiles.initialize(pref, snapshot, prefs_cfg)
        pref.chmod(0o600)

    setup.preflight.append(preflight)
    setup.activate.append(activate)


def doctor(cfg, path, data):
    def inspect():
        if not cfg.get('profile_preferences_file'):
            return 'not configured (optional for existing deployments)'
        pref = path.parent / cfg['profile_preferences_file']
        check_file(pref, require_service_user(data))
        profiles.load(pref, cfg)
        return 'profile schema, owner and team verified'
    return {'profile_preferences_file': inspect}


def audience(cfg, channel, actor):
    try:
        data = profiles.load(cfg['profile_preferences_file'], cfg)
    except (KeyError, OSError, ValueError, TypeError, RegistryUnavailable):
        data = {}
    profile = data.get('profiles', {}).get(channel)
    isolated = cfg.get('isolated_context') or (profile or {}).get('isolated_context')
    user = (data.get('users', {}).get(actor) or {}) if actor and not isolated else {}
    return user.get('audience_overlay') or {}, profiles.resolve_announce_tool_reuse(cfg, profile, user), bool(data)


from azimuthd.core.plugin_registry import Plugin, deferred
from . import context

PLUGIN = Plugin(
    cli=deferred('.cli', 'register', package=__package__), initialize=initialize, doctor=doctor, context=context.provide, http=deferred('.surface', 'router', package=__package__),
    hooks={'announce_tool_reuse': profiles.resolve_announce_tool_reuse, 'audience': audience, 'profile_registry': lambda: profiles},
)
