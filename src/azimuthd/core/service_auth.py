"""Long-lived local service principals, distinct from worker task leases."""
from .platform_registry import supports, behavior
from dataclasses import dataclass
import hmac
import re
from ipaddress import ip_address
from pathlib import Path

MODEL_CATALOG_SERVICE = 'model-catalog-watch'


def target_authorizer(config):
    """Keep catalog delivery on its configured private C2C target."""
    def authorize(context, target, operation):
        if context.get('caller_service') != MODEL_CATALOG_SERVICE:
            return True
        # Status on the producer's own receipts short-circuits before the
        # cross-source authorization hook. All other status reads are denied.
        allowed = service_table(config).get(MODEL_CATALOG_SERVICE, {}).get('default_target', {})
        return (operation == 'c2c' and supports(target.platform, 'private_c2c_push')
                and target.platform == allowed.get('platform') and target.channel == allowed.get('channel'))
    return authorize


def service_table(config, *, mutable=False):
    """Canonical local service principal declarations."""
    if mutable:
        return config.setdefault('services', {})
    return config.get('services', {})


def service_credential(headers):
    return headers.get('x-cortex-service')


def configured_credential(config, name):
    credential = _credential(service_table(config).get(name, {}))
    if not credential:
        raise ValueError('missing Cortex service credential: ' + name)
    return credential


def _credential(spec):
    if not spec.get('enabled', True):
        return ''
    path = spec.get('credential_file')
    return Path(path).read_text().strip() if path else spec.get('credential', '')


@dataclass(frozen=True)
class Principal:
    name: str
    config: dict


class ServiceAuth:
    def __init__(self, config):
        self.config = config

    def authenticate(self, credential, host, *, operation=None):
        try:
            local = ip_address(host).is_loopback
        except ValueError:
            local = False
        if not local:
            raise PermissionError('companion_requires_local_transport')
        if not credential:
            raise PermissionError('companion_credential_required')
        for name, cfg in service_table(self.config).items():
            try:
                expected = _credential(cfg)
            except (OSError, ValueError):
                continue
            if expected and hmac.compare_digest(expected.encode(), credential.encode()):
                # Omitted operations is the legacy local-producer contract.
                # An explicit empty allowlist denies all operations. Owner-
                # only endpoints must never accept a producer credential,
                # regardless of an operation declaration.
                if 'operations' in cfg and operation not in set(cfg['operations']):
                    raise PermissionError('companion_operation_forbidden')
                return Principal(name, cfg)
        raise PermissionError('companion_credential_unknown')

def _edges(config, source):
    exact = (config.get('session_target_edges') or {}).get(source.session_id, ())
    channel = f'{source.target.platform}:{source.target.channel}'
    shared = (config.get('channel_target_edges') or {}).get(channel, ())
    return (*exact, *shared)


def binding_lookup_allowed(config, source, session_id):
    if not (source.config.get('public') or source.config.get('semi_public')):
        return True
    return any(edge.get('session_id') == session_id and 'read' in edge.get('operations', ())
               for edge in _edges(config, source))


def coordinator_slack_target(source, target):
    from .platform_registry import behavior
    return behavior(source.target.platform, 'coordinator_target', source, target, default=False)


def coordinator_slack_worker(source, worker):
    from .platform_registry import behavior
    return behavior(source.target.platform, 'coordinator_worker', source, worker, default=False)


def session_target_allowed(config, source, target, operation, session_id=None, *, target_session=None):
    restricted = source.config.get('public') or source.config.get('semi_public')
    if not restricted:
        return True
    if session_id == source.session_id or (session_id is None and target == source.target):
        return True
    if source.config.get('public'):
        # Preserve native same-channel public delivery, not cross-session reads.
        return (session_id is None and operation not in {'read', 'discover'}
                and (target.platform, target.channel) == (source.target.platform, source.target.channel))
    if session_id is None:
        if ((target.platform, target.channel) == (source.target.platform, source.target.channel)
                and operation in {'display', 'c2c', 'recovery'}):
            return True
        if operation == 'c2c' and coordinator_slack_target(source, target):
            if target.thread is None or (target_session and target_session.target == target
                                         and coordinator_slack_worker(source, target_session)):
                return True
    for edge in _edges(config, source):
        address = edge.get('target', {})
        if (operation in edge.get('operations', ()) and
                (session_id is None or edge.get('session_id') == session_id) and
                (target.platform, target.channel, target.thread) ==
                (address.get('platform'), address.get('channel'), address.get('thread'))):
            return True
    return False


def restricted_c2c_allowed(scope, body, target):
    """A service may post text-only C2C to an explicitly configured Slack channel."""
    prefix = scope.get('request_key_prefix') if isinstance(scope, dict) else None
    return bool(
        prefix and target and supports(target.platform, 'private_c2c_push') and target.channel
        and target.channel in scope.get('channels', ())
        and body.mode == 'c2c'
        and body.request_key.startswith(prefix) and len(body.request_key) > len(prefix)
        and ((body.destination == 'new_thread' and target.thread is None)
             or (body.destination == 'existing' and target.thread
                 and re.fullmatch(r'[0-9]+\.[0-9]{6}', target.thread) and not body.title))
        and all(getattr(body, field, None) is None
                for field in ('model', 'harness', 'effort', 'role', 'dispatch_kind', 'stage'))
        and not any((body.source_label, body.replace_message_id, body.reply_to_message_id))
        and not behavior(target.platform, 'active_legacy_send_options', body, default=False)
        and all(p.kind in {'text', 'markdown'} and not (p.path or p.files) for p in body.parts)
    )
