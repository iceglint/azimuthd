"""Project the bound registry according to the admitted turn's prompt profile."""
import json

from azimuthd.core.authority.grant import Audience, session_grant
from azimuthd.core.edge.ports.contracts import ContextSection, CortexError
from azimuthd.core.cognition.projection.instructions.policy_packs import capability_facts
from azimuthd.core.capabilities.plugins.plugin_registry import ContextContribution
from azimuthd.core.cognition.projection.prompts import _text_version, effective_role

from azimuthd.plugins.preferences import profiles


def registry_config(config):
    """Resolve a host-wired content binding, never a source of authority."""
    if config.get('profile_preferences_file'):
        return config
    return {**config, **(config.get('_authority_profile') or {})}


def legacy_profile_path(config):
    """A bound audience/memory domain supersedes ordinary registry personalization."""
    if config.get('audience_context') or config.get('memory_domain'):
        return None
    return config.get('profile_preferences_file')


def _profile_channel(session, cfg, *, limited):
    physical = str(session.target.channel)
    if limited:
        # A non-registry address (e.g. a Surface name) has no channel-only
        # layer. Never fall back to the private host-selected profile.
        return physical if profiles.is_channel_id(physical) else None
    return str(cfg.get('profile_channel') or physical)


def management_view(session, actor, *, minimal=False, data=None):
    grant = session_grant(session)
    cfg = registry_config(session.config)
    limited = not private_personalization(session)
    channel = _profile_channel(session, cfg, limited=limited)
    return profiles.for_channel(
        {**cfg, 'outlet_platform': session.target.platform, 'access': grant.audience.value}, channel,
        include_digests=False, restricted=limited, channel_only=minimal or limited,
        actor=actor if not limited else None, data=data,
    )


def private_personalization(session):
    grant = session_grant(session)
    return (grant.audience == Audience.PRIVATE and grant.prompt_profile.private_context
            and not session.config.get('isolated_context'))


def calibration_key(target, actor, grant):
    # Private calibration keeps the established personal entry. A shared
    # conversation never imports that entry (or another shared room's draft).
    if grant.audience == Audience.PRIVATE:
        return actor
    return f'{grant.audience}:{target.platform}:{target.channel}:{actor}'


def calibration_slot(session, actor):
    grant = session_grant(session)
    field = f'{session.target.platform}:{session.target.channel}'
    if (actor and grant.prompt_profile.actor == f'{session.target.platform}:{actor}'
            and grant.prompt_profile.calibration and grant.allows('calibration', field)):
        return calibration_key(session.target, actor, grant)
    return None


def _review_preferences(session):
    cfg = session.config
    if not legacy_profile_path(cfg):
        return ContextContribution()
    try:
        registry = profiles.for_channel(
            {**cfg, 'outlet_platform': session.target.platform}, str(session.target.channel),
            include_digests=False, restricted=True, channel_only=True,
        )
        registry['layers'] = [
            {**layer, 'blocks': [b for b in layer['blocks'] if b.get('tier') == 'hot']}
            for layer in registry['layers'] if layer['scope'] == 'channel'
        ]
        pack, _ = profiles.model_view(registry, role='review', gates=capability_facts(session, review=True),
                                      separate_authority=True)
    except Exception:
        return ContextContribution()
    if not pack['layers']:
        return ContextContribution()
    return ContextContribution((ContextSection(
        kind='preferences', role='user', source='',
        text=_limited_text(pack), reason='review-channel preferences',
    ),))


def _limited_text(pack):
    return '\n'.join(['Conversation preferences:',
                      *(f"### {b['id']}\n{b['text'].strip()}"
                        for layer in pack['layers'] for b in layer['blocks'])])


_PROFILE_REVOCATION = ('Profile preferences — current complete snapshot: no active preferences. '
                       'Stop applying earlier preference snapshots. Task instructions still apply.')
_CALIBRATION_REVOCATION = 'No applicable calibration for this turn. Stop applying any prior speaker calibration.'


def _authority(session, request, cfg, data, role, gates, *, channel):
    grant = session_grant(session)
    human_rules = grant.prompt_profile.human_authority
    if grant.audience == Audience.PUBLIC or not (human_rules or grant.allows('host_ops')):
        return ''
    origins = {(origin['platform'], origin['channel']) for origin in request.authority_origins
               if origin.get('platform') and origin.get('channel')}
    here = (session.target.platform, str(session.target.channel))
    def selected(platform, channel):
        return profiles.for_channel({**cfg, 'outlet_platform': platform, 'access': grant.audience.value}, channel,
                                    data=data, include_digests=False)
    active = profiles.authority_rules
    prefixes = ('sec-auth-',) if human_rules else ('sec-auth-deny-',)
    rules = active({'layers': [{'scope': 'global', 'blocks': data['global']}]}, role=role, gates=gates,
                   prefixes=prefixes)
    if channel is not None:
        rules += active(selected(here[0], channel), role=role, gates=gates, scopes={'tag', 'channel'}, prefixes=prefixes)
    lines = [f'[{key}] {body}' for key, body in rules]
    # Same-field identity is physical even when its registry key is an alias.
    # A distinct origin still selects its own profile, not the destination's.
    for platform, channel in sorted(origins - {here}):
        carried = active(selected(platform, channel), role=role, gates=gates, scopes={'tag', 'channel'},
                         prefixes=('sec-auth-ask-', 'sec-auth-deny-') if human_rules else prefixes)
        if carried:
            lines.append('Source restrictions remain in force after delegation:')
            lines.extend(f'[{key}] {body}' for key, body in carried)
    return '\n'.join(lines)


def _calibration_section(entry):
    from azimuthd.plugins.calibration.overlay import USER_CONTRACT

    block = next((b for b in (entry or {}).get('blocks', ()) if b['id'] == 'audience-calibration'), None)
    text = USER_CONTRACT + '\n' + block['text'] if block else ''
    return ContextSection(
        kind='memory', static_key='audience_calibration', role='user', source='',
        text=text, reason='admitted speaker calibration', static_version=_text_version(text),
        metadata={'revocation_text': _CALIBRATION_REVOCATION},
    )


def provide(session, request):
    if request.isolated_review:
        return _review_preferences(session)
    cfg = registry_config(session.config)
    grant = session_grant(session)
    bound = cfg.get('profile_preferences_file')
    limited = not private_personalization(session)
    channel = _profile_channel(session, cfg, limited=limited)
    # Some shared bindings carry only the host registry reference. Consume
    # their own channel layer, never inherited/global personalization.
    pref_file = legacy_profile_path(cfg if limited else session.config) if channel is not None else None
    slot = calibration_slot(session, request.actor) if not session.config.get('isolated_context') else None
    role, gates = effective_role(session), capability_facts(session)

    try:
        explicit_authority_binding = bool(session.config.get('_authority_profile'))
        data = profiles.load(bound, cfg) if bound and (
            pref_file or slot or explicit_authority_binding and grant.prompt_profile.human_authority) else None
        authority = _authority(session, request, cfg, data, role, gates, channel=channel) if data is not None else ''
        # Calibration has a separate projection because the ordinary preference
        # registry can be replaced by a bound member/memory domain.
        entry = data.get('users', {}).get(slot) if data is not None and slot else None
        if not pref_file:
            return ContextContribution((
                ContextSection(kind='preferences', static_key='profile_preferences', role='user',
                               source='', text='', reason='no active legacy profile binding',
                               metadata={'revocation_text': _PROFILE_REVOCATION}, static_version='empty'),
                _calibration_section(entry),
            ), authority_text=authority)
        # Bind personal rules to the authenticated speaker. The calibration
        # block has its own section, including for memory-domain profiles.
        personal = (request.actor if not limited and grant.prompt_profile.human_authority
                    and grant.prompt_profile.actor == f'{session.target.platform}:{request.actor}' else None)
        registry = management_view(session, personal, minimal=request.minimal, data=data)
        for layer in registry['layers']:
            if layer['scope'] == 'user':
                layer['blocks'] = [b for b in layer['blocks'] if b['id'] != 'audience-calibration']
                if not layer['blocks']:
                    registry.pop('actor', None)
        if registry.get('isolated_context'):
            entry = None
        index = request.pref_read and not limited and not request.minimal and not registry.get('isolated_context')
        pack, readable = profiles.model_view(registry, role=role, gates=gates, index=index, separate_authority=True)
    except Exception as exc:
        raise CortexError('preference_context_unavailable',
                          'Preferences could not be loaded.' if limited else str(exc),
                          category='context') from None

    legacy = not any(profiles.projection_fields(b) for layer in registry['layers'] for b in layer['blocks'])
    include = bool(pack['layers'] or pack['index'] or (legacy and pack.get('inherit_global', True) and not limited))
    text = (_limited_text(pack) if limited else pack['text']) if include else ''
    if readable:
        text += (f"To read the complete applicable rule, use pref-read <scope/ID> --revision {pack['revision']} "
                 "(or task tool preference_read).\n")
    if grant.allows('preferences.write', f'{session.target.platform}:{session.target.channel}') and not limited:
        text += ("授权使用 azimuthctl pref set/remove 时，同次用 --summary 说明具体改动，"
                 "--evidence 或 --why 简述依据；原话坐标留在来源记录。\n")
    metadata = {
        'isolated_context': bool(pack.get('isolated_context')),
        'sources_stripped': True,
        'announce_tool_reuse': profiles.resolve_announce_tool_reuse(
            cfg, data['profiles'].get(pack['channel_id']), entry) if not limited else False,
        'revocation_text': _PROFILE_REVOCATION,
    }
    if not limited:
        metadata.update(profile=pack['profile'], revision=pack['revision'], channel_id=pack['channel_id'],
                        tags=pack['tags'], inherit_global=pack.get('inherit_global', True),
                        inherit_outlet_tags=pack.get('inherit_outlet_tags', True))
    if readable:
        metadata['preference_projection'] = {
            'revision': pack['revision'], 'rules': readable,
            'binding': profiles._digest([pref_file, pack['channel_id'], pack['team_id'], pack['owner_user_id']]),
        }
    return ContextContribution((
        ContextSection(kind='preferences', static_key='profile_preferences', role='user',
                       source='' if limited else str(pref_file), text=text, variant='compact-no-sources',
                       reason='active scoped preferences' if text else 'no active preferences',
                       metadata=metadata, static_version=_text_version(text)),
        _calibration_section(entry),
    ), bool(pack.get('isolated_context')), tuple({'scope': 'global', 'blocks': [{'id': b['id'], 'text': b['text']}]}
            for layer in registry['layers'] if not limited and layer['scope'] == 'global' for b in layer['blocks']
            if b['id'] == 'policy-pack-selection'), authority_text=authority)
