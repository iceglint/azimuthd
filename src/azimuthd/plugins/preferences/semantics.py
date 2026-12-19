"""Deterministic governing-preference lookup for source channels."""
import copy
from azimuthd.plugins.preferences import profiles as preferences

def governing_context(cfg, payload, data):
    if payload.get('governing_preferences') is not None:
        return payload['governing_preferences']
    focus = set(payload.get('focus_sources', []))
    sources = sorted(payload.get('sources', []), key=lambda s: bool(focus) and s.get('id') not in focus)
    channel = next((s.get('channel') for s in sources if s.get('channel')), None)
    if channel:
        pack = preferences.for_channel(cfg, channel, data=data, include_digests=False)
        ctx = {'contract': preferences.CONTRACT, 'layers': pack['layers']}
        if not pack.get('inherit_global', True):
            ctx['inherit_global'] = False
        if not pack.get('inherit_outlet_tags', True):
            ctx['inherit_outlet_tags'] = False
        return ctx
    layers = [{'scope': 'global', 'blocks': copy.deepcopy(data.get('global', []))}]
    return {'contract': preferences.CONTRACT, 'layers': layers}
