"""Read-only model and runtime evidence projections for inspect."""
from dataclasses import asdict

from azimuthd.core.edge.ports.harness_registry import access_level, assess_capabilities
from azimuthd.core.policy.models.model_roles import roles_for_target, unpack_session


def _identity(spec):
    return {key: spec.get(key) for key in ('harness', 'provider', 'model', 'effort')}


def project_session(data):
    session = unpack_session(data)
    cfg = session.get('config') or {}
    actual = _identity({**cfg, 'harness': session['harness']})
    observed = cfg.get('runtime_model_evidence')
    # Never attribute an observation to a subsequent model switch.
    if (not session.get('native_session_id') or not observed
            or any(observed[k] != actual[k] for k in actual if k in observed)):
        observed = None
    binding = cfg.get('model_binding') or {}
    return {**actual, 'target': session['target'], 'role': binding.get('role'),
            'binding': {k: binding[k] for k in ('source', 'pinned', 'fallbacks', 'no_fallback')
                        if k in binding} | _identity(binding) if binding else None,
            'model_capabilities': asdict(assess_capabilities(
                {**cfg, 'harness': actual['harness']}, access_level(cfg))),
            'runtime_model_evidence': observed}


def target_roles(root, table, platform, channel):
    from azimuthd.core.host.lifecycle.inspect_cli import capability_spec, fallback_facts
    return {name: {'model': _identity(model),
                   'fallback': fallback_facts(root, table, model, platform, channel,
                                              runtime_spec=capability_spec(root, table, model, platform, channel))}
            for name in sorted(roles_for_target(table.data, platform, channel))
            for model, _, _ in [table.model(platform, channel, override='role:' + name)]}


def session_facts(root, table, row):
    from azimuthd.core.host.lifecycle.inspect_cli import fallback_facts
    here = row['target']
    bound = row['binding'] or row
    primary = {k: v for k, v in bound.items() if k in
               {'harness', 'model', 'provider', 'effort', 'fallbacks', 'no_fallback'} and v is not None}
    primary.setdefault('model', 'default')
    return {**row, 'fallback': fallback_facts(root, table, primary, here['platform'], here['channel'])}
