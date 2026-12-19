"""Provisioning and safe read-only summaries of the profile registry."""

from azimuthd.tools.process.config_guard import check_file, require_service_user

from azimuthd.plugins.preferences import profiles
from azimuthd.plugins.preferences.remote_registry import RegistryUnavailable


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
    cfg = context.registry_config(cfg)
    try:
        data = profiles.load(cfg['profile_preferences_file'], cfg)
    except (KeyError, OSError, ValueError, TypeError, RegistryUnavailable):
        data = {}
    profile = data.get('profiles', {}).get(channel)
    isolated = cfg.get('isolated_context') or (profile or {}).get('isolated_context')
    # Callers use the admitted session snapshot; a naked actor is not a binding.
    from types import SimpleNamespace
    platform = cfg.get('outlet_platform') or ('qq' if str(channel).isdigit() else 'slack')
    session = SimpleNamespace(config=cfg, target=SimpleNamespace(platform=platform, channel=channel))
    slot = context.calibration_slot(session, actor) if not isolated else None
    user = (data.get('users', {}).get(slot) or {}) if slot else {}
    return user.get('audience_overlay') or {}, profiles.resolve_announce_tool_reuse(cfg, profile, user), bool(data)


from azimuthd.core.capabilities.plugins.plugin_registry import Plugin, deferred
from azimuthd.plugins.preferences import context

def cognitive_preferences():
    from azimuthd.plugins.preferences.cognitive_backend import migrate, rollback
    return migrate, rollback


PLUGIN = Plugin(
    cli=deferred('.cli', 'register', package=__package__), initialize=initialize, doctor=doctor, context=context.provide, http=deferred('.surface', 'router', package=__package__),
    hooks={'announce_tool_reuse': profiles.resolve_announce_tool_reuse, 'audience': audience, 'profile_registry': lambda: profiles,
           'cognitive_preferences': cognitive_preferences},
)
