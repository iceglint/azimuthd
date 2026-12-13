"""Project active profile cards through the Core context SPI."""
import json

from cortex.contracts import ContextSection, CortexError
from cortex.plugin_registry import ContextContribution
from cortex.prompts import _text_version

from . import profiles


def _review(session):
    from cortex.prompts import REVIEW_CHANNEL

    cfg = session.config
    channel = session.target.channel
    # A context-profile override can turn on isolation elsewhere, but cannot opt
    # a business channel's preferences into independent review.
    if REVIEW_CHANNEL and channel == REVIEW_CHANNEL and cfg.get('profile_preferences_file'):
        try:
            pack = profiles.for_channel(
                {**cfg, 'outlet_platform': session.target.platform, 'isolated_context': True},
                channel,
                include_digests=False,
                include_sources=False,
                channel_only=True,
                actor=None,
            )
        except Exception:
            raise CortexError('preference_context_unavailable',
                              'Independent review channel preferences could not be loaded.',
                              category='context') from None
        rules = [
            rule for layer in pack.get('layers', ())
            if layer['scope'] == 'channel' and layer['target'] == channel
            for rule in layer.get('blocks', ())
        ]
        if rules:
            # Do not carry the registry-wide revision into the review projection.
            text = '\n'.join([
                'Profile preferences — current complete snapshot.',
                'Only this channel layer applies to the independent review; it does not grant new authority.',
                '', f'## [channel:{channel}]',
                *(f"### {rule['id']}\n{rule['text'].strip()}" for rule in rules),
                'End Profile preferences.',
            ])
            return ContextContribution((ContextSection(
                kind='preferences', static_key='profile_preferences', role='user', source='cortex_plugins.preferences.profiles:for_channel',
                text=text, variant='compact-no-sources', reason='independent review channel preferences only',
                metadata={
                    'channel_id': channel,
                    'inherit_global': False, 'inherit_outlet_tags': False, 'isolated_context': True,
                    'tags': [], 'sources_stripped': True,
                },
                continuation_text=('[Independent review channel preferences unchanged; '
                                   'continue following the active channel preferences.]'),
            ),))
    return ContextContribution()


def provide(session, request):
    if request.isolated_review:
        return _review(session)
    cfg, actor, minimal = session.config, request.actor, request.minimal
    pref_file = cfg.get('profile_preferences_file')
    isolated_profile = bool(cfg.get('isolated_context'))
    if pref_file:
        channel_key = str(cfg.get('profile_channel') or session.target.channel)
        try:
            pack = profiles.for_channel(
                {**cfg, 'outlet_platform': session.target.platform},
                channel_key,
                include_digests=False,
                include_sources=False,
                restricted=bool(cfg.get('public') or cfg.get('semi_public')),
                channel_only=minimal,
                actor=actor,
            )
        except Exception as exc:
            raise CortexError('preference_context_unavailable', str(exc), category='context') from exc
        if pack.get('isolated_context'):
            isolated_profile = True
        has_blocks = any(layer.get('blocks') for layer in pack.get('layers', ()))
        include_prefs = has_blocks or pack.get('inherit_global', True)
        pref_text = pack['text'] if include_prefs else ''
        pref_version = json.dumps([pack['profile'], pack['revision'], _text_version(pref_text)],
                                  ensure_ascii=False, separators=(',', ':'))
        if pack.get('actor'):
            pref_version = json.dumps([pref_version, pack['actor']], ensure_ascii=False)
        return ContextContribution((
            ContextSection(
                kind='preferences', static_key='profile_preferences',
                role='user',
                source=str(pref_file),
                text=pref_text,
                variant='compact-no-sources',
                reason=(
                    f"active profile={pack['profile']} rev={pack['revision']} tags={pack['tags']}"
                    if include_prefs
                    else f"isolated clean-slate profile={pack['profile']} rev={pack['revision']} (0 active blocks)"
                ),
                metadata={
                    'profile': pack['profile'],
                    'revision': pack['revision'],
                    'channel_id': pack['channel_id'],
                    'tags': pack['tags'],
                    'inherit_global': pack.get('inherit_global', True),
                    'inherit_outlet_tags': pack.get('inherit_outlet_tags', True),
                    'isolated_context': bool(pack.get('isolated_context', False)),
                    'sources_stripped': True,
                    **({'announce_tool_reuse': pack['announce_tool_reuse']} if 'announce_tool_reuse' in pack else {}),
                    **({'actor': pack['actor']} if pack.get('actor') else {}),
                    **({} if include_prefs else {'revocation_text': (
                        'Profile preferences — current complete snapshot: no active preferences. '
                        'This replaces earlier Profile preferences snapshots in this conversation; '
                        'stop applying those earlier preferences. Current task instructions still apply.'
                    )}),
                },
                static_version=pref_version if include_prefs else 'empty',
                continuation_text=(
                    f"[Profile preferences unchanged (profile={pack['profile']}, revision={pack['revision']}); "
                    "continue following the active preferences from earlier in this conversation.]"
                ),
            ),
        ), isolated_profile, tuple(pack['layers']))
    else:
        return ContextContribution((
            ContextSection(
                kind='preferences', static_key='profile_preferences',
                role='user',
                source='',
                text='',
                variant='compact-no-sources',
                reason='no profile_preferences_file configured',
            ),
        ))
