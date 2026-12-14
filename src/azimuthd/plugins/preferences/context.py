"""Project one owner-bound registry into a model-safe context DTO."""
import json

from azimuthd.core.contracts import ContextSection, CortexError
from azimuthd.core.instructions.policy_packs import capability_facts
from azimuthd.core.managed_actions import private_prompt_unavailable
from azimuthd.core.plugin_registry import ContextContribution
from azimuthd.core.prompts import _text_version, effective_role

from . import profiles


def restricted(session):
    return private_prompt_unavailable(session.config)


def management_view(session, actor, *, minimal=False, restricted_actor=False):
    cfg = session.config
    limited = restricted(session) or restricted_actor
    channel = str(session.target.channel if limited else cfg.get('profile_channel') or session.target.channel)
    return profiles.for_channel(
        {**cfg, 'outlet_platform': session.target.platform}, channel,
        include_digests=False, restricted=limited, channel_only=minimal or limited,
        actor=actor,
    )


def provide(session, request):
    if request.isolated_review:
        return ContextContribution()
    cfg = session.config
    pref_file = cfg.get('profile_preferences_file')
    if not pref_file:
        return ContextContribution((ContextSection(
            kind='preferences', static_key='profile_preferences', role='user',
            source='', text='', reason='no profile_preferences_file configured',
        ),))
    limited = restricted(session) or request.restricted_actor
    try:
        registry = management_view(session, request.actor, minimal=request.minimal,
                                   restricted_actor=request.restricted_actor)
        gates = capability_facts(session, owner=request.owner)
        role = effective_role(session)
        index = (request.pref_read and not limited and not request.minimal
                 and not registry.get('isolated_context'))
        pack, readable = profiles.model_view(registry, role=role, gates=gates, index=index)
    except Exception as exc:
        raise CortexError('preference_context_unavailable',
                          'Preferences could not be loaded.' if limited else str(exc),
                          category='context') from None

    legacy = not any(profiles.projection_fields(b) for layer in registry['layers'] for b in layer['blocks'])
    include = bool(pack['layers'] or pack['index'] or (legacy and pack.get('inherit_global', True) and not limited))
    text = pack['text'] if include else ''
    if limited and text:
        # Only this front door's own layer; do not reveal registry-wide revision,
        # source paths, or metadata about any removed/ineligible rules.
        text = '\n'.join(['Conversation preferences:',
                         *(f"### {b['id']}\n{b['text'].strip()}"
                           for layer in pack['layers'] for b in layer['blocks'])])
    if readable:
        text += (f"To read the complete applicable rule, use pref-read <scope/ID> --revision {pack['revision']} "
                 "(or task tool preference_read).\n")
    version = json.dumps([pack['profile'], None if limited else pack['revision'], _text_version(text),
                          sorted(gates), role, limited, pack.get('actor')], ensure_ascii=False)
    metadata = {
        'isolated_context': bool(pack.get('isolated_context')),
        'sources_stripped': True,
        'announce_tool_reuse': pack.get('announce_tool_reuse', False),
        'revocation_text': ('Profile preferences — current complete snapshot: no active preferences. '
                            'Stop applying earlier preference snapshots. Task instructions still apply.'),
    }
    if not limited:
        metadata.update(profile=pack['profile'], revision=pack['revision'], channel_id=pack['channel_id'],
                        tags=pack['tags'], **({'actor': pack['actor']} if pack.get('actor') else {}),
                        inherit_global=pack.get('inherit_global', True),
                        inherit_outlet_tags=pack.get('inherit_outlet_tags', True))
    if readable:
        metadata['preference_projection'] = {
            'revision': pack['revision'], 'rules': readable,
            'binding': profiles._digest([cfg['profile_preferences_file'], pack['channel_id'],
                                          pack['team_id'], pack['owner_user_id']]),
        }
    return ContextContribution((
        ContextSection(kind='preferences', static_key='profile_preferences', role='user',
                       source='' if limited else str(pref_file), text=text, variant='compact-no-sources',
                       reason='active scoped preferences' if include else 'no active preferences',
                       metadata=metadata, static_version=version if include else 'empty',
                       continuation_text=('[Conversation preferences unchanged.]' if limited else
                           f"[Profile preferences unchanged (profile={pack['profile']}, revision={pack['revision']}); "
                           "continue following the active preferences from earlier in this conversation.]")),
    ), bool(pack.get('isolated_context')), tuple({'scope': 'global', 'blocks': [{'id': b['id'], 'text': b['text']}]} for layer in registry['layers']
            if not limited and layer['scope'] == 'global' for b in layer['blocks']
            if b['id'] == 'policy-pack-selection'))
