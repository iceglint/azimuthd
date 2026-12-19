"""Southbound extension contract. Installing an entry point does not start it."""
from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from importlib.metadata import EntryPoint, entry_points

from azimuthd.core.edge.ports.entrypoints import declared, installed
from pathlib import Path
import tomllib
from typing import Callable, Protocol, Sequence, Mapping, Literal

from azimuthd.core.edge.ports.contracts import CortexError, Emit, InputBox, InputItem, InterruptResult, Session, TurnResult

GROUP = 'azimuthd.harnesses'
SOURCE_PROJECT = '_cortex_source_project.toml'


class HarnessRun(Protocol):
    """One session's execution owner, reused only on the same native route.

    Emit started with the actual native ID and consumed only with native input
    evidence. Report errors as CortexError; uncertain input must not be replayed.
    Interrupt/close must settle or reap native work, not just stop reading it.
    """
    native_session_id: str | None
    side_effects: bool
    output_seen: bool

    async def run(self, session: Session, box: InputBox, emit: Emit) -> TurnResult: ...
    async def steer(self, turn_id: str, items: Sequence[InputItem]) -> None: ...
    async def interrupt(self, turn_id: str) -> InterruptResult: ...
    def uncertain_steer_ids(self, turn_id: str) -> frozenset[str] | None: ...
    async def close(self) -> None: ...


@dataclass(frozen=True)
class ForkPoint:
    """Native evidence for an input or an assistant point, not an IM message."""
    input_id: str | None
    turn_id: str | None
    input_ids: tuple[str, ...]
    item_id: str
    text: str


class HarnessFactory(Protocol):
    def __call__(self, *, transcriber=None) -> HarnessRun: ...


class NativeFork(Protocol):
    async def __call__(self, session: Session, point: ForkPoint, *, request_key: str,
                       lease_values: tuple[str, ...]) -> str: ...


class HarnessAdapter(Protocol):
    """A lazy entry-point object named by its packaging entry, not by its class."""
    @property
    def create(self) -> HarnessFactory:
        """Construct an owner (accepts keyword transcriber=None)."""
        ...

    @property
    def prepare_local(self) -> Callable[[Session], Session] | None: ...

    @property
    def local_failure_uncertain(self) -> bool: ...

    @property
    def fork(self) -> NativeFork | None:
        """Fork from verified native evidence, or None if not supported."""
        ...


@dataclass(frozen=True)
class HarnessRegistration:
    """Convenience value for implementing HarnessAdapter."""
    create: HarnessFactory
    prepare_local: Callable[[Session], Session] | None = None
    fork: NativeFork | None = None
    local_failure_uncertain: bool = True
    capabilities: Callable | None = None
    binding_identity: Callable[[Mapping], str] | None = None
    provider_binding: bool = False
    generated_image_root: Callable[[Mapping, str], Path | None] | None = None


def native_key(backend, config):
    """An adapter owns the parts of its route that distinguish native identities."""
    identity = getattr(get(backend), 'binding_identity', None)
    key = identity(config) if identity is not None else backend
    if account := config.get('_credential_account'):
        return f'{key}@credential:{account}'
    return key


def provider_native(backend):
    return bool(getattr(get(backend), 'provider_binding', False))


@dataclass(frozen=True)
class CapabilityDecision:
    status: Literal['support', 'deny', 'unknown']
    reason: str


def access_level(config):
    return model_policy().execution_scope(config)[0]


def assess_capabilities(spec, access_level, required_features=()):
    """Pure decision using declarations and the supplied host configuration."""
    access, restricted = model_policy().execution_scope(spec, access_level)
    return _assess(spec, access, restricted, required_features)


def _assess(spec, access_level, needs_isolation, required_features):
    adapter = get(spec.get('harness') or spec.get('backend'))
    declaration = getattr(adapter, 'capabilities', None)
    if declaration is None:
        return CapabilityDecision('unknown', 'harness_capabilities_undeclared')
    evidence = declaration(spec, access_level) if callable(declaration) else declaration
    if not isinstance(evidence, Mapping):
        return CapabilityDecision('unknown', 'harness_capabilities_undeclared')
    required = set(required_features or ())
    if needs_isolation:
        required.update(('hard_sandbox', 'secret_isolated'))
    elif model_policy().explicit_credential_isolation(spec):
        required.add('secret_isolated')
    unknown = False
    for feature in sorted(required):
        supported = evidence.get(feature)
        if supported is False:
            return CapabilityDecision('deny', feature + '_unsupported')
        unknown |= supported is not True
    if spec.get('effort'):
        efforts = evidence.get('efforts')
        if efforts is not None and spec['effort'] not in efforts:
            return CapabilityDecision('deny', 'unsupported_effort')
    return CapabilityDecision('unknown', 'required_capability_unverified') if unknown else CapabilityDecision('support', 'declared_capabilities_satisfied')


def require_capabilities(spec, access, required_features=()):
    access, restricted = model_policy().execution_scope(spec, access)
    decision = _assess(spec, access, restricted, required_features)
    if decision.status == 'deny' or decision.status == 'unknown' and (
            restricted or required_features or model_policy().explicit_credential_isolation(spec)):
        raise CortexError('harness_capability_denied', decision.reason, category='configuration')
    return decision


def require_session_capabilities(session):
    return require_capabilities({**session.config, 'harness': session.harness},
                                None, session.config.get('required_features') or ())


def source_entries(document):
    return declared('harnesses', tomllib.loads(document.decode('utf-8')).get('project', {}).get('entry-points', {}))


def names():
    """List declarations without importing backends."""
    return tuple(_extensions())


def _source_document():
    # A generation pins declarations as well as adapter implementations.
    pinned = getattr(__loader__, 'image', None)
    if pinned is not None:
        try:
            return pinned.read_bytes(SOURCE_PROJECT)
        except FileNotFoundError:
            return b''
    project = Path(__file__).resolve().parents[5] / 'pyproject.toml'
    if project.is_file() and project.parent / 'src/azimuthd/core/edge/ports/harness_registry.py' == Path(__file__).resolve():
        return project.read_bytes()
    return b''


@lru_cache(maxsize=8)
def _runtime_entry(port):
    group = 'azimuthd.harness_runtime'
    doc = _source_document()
    source = (tomllib.loads(doc.decode()).get('project', {}).get('entry-points', {}).get(group, {})
              if doc else {})
    if port in source:
        return EntryPoint(port, source[port], group)
    candidates = [ep for ep in entry_points(group=group) if ep.name == port]
    if len(candidates) != 1:
        raise CortexError('harness_runtime_port_unavailable', port, category='configuration')
    return candidates[0]


def create_session_runner(session, *, transcriber_factory=None) -> HarnessRun:
    """Create the packaged execution coordinator through the Harness port."""
    return _runtime_entry('runner').load()(session, transcriber_factory=transcriber_factory)


def model_policy():
    return _runtime_entry('model_policy').load()()


def managed_audio(session, backend, **recognizers):
    return _runtime_entry('managed_audio').load()(session, backend, **recognizers)


@lru_cache(maxsize=1)
def voice_runtime():
    return _runtime_entry('voice').load()()


def register_voice_cli(subparsers):
    return _runtime_entry('voice_cli').load()(subparsers)


def sweep_host_tool_descendants(group, worker_pid):
    return _runtime_entry('process_planes').load()(group, worker_pid)


def structured_runner(backend, chosen, settings):
    return _runtime_entry('structured_inference').load()(backend, chosen, settings)


def native_context():
    return _runtime_entry('native_context').load()()


def read_native_usage(engine, root, native_id, retrieval_root):
    return _runtime_entry('native_usage').load()(engine, root, native_id, retrieval_root)


def runtime_credentials():
    return _runtime_entry('credentials').load()()


def host_policy():
    return _runtime_entry('host_diagnostics').load()()


def diagnose_host_harness(preferred, config, route_data, *, check, add):
    return host_policy().diagnose(preferred, config, route_data, check=check, add=add)


def opencode_main(argv=None):
    return _runtime_entry('opencode_cli').load()(argv)


def turn_policy():
    return _runtime_entry('turn_policy').load()()


def prompt_transport():
    return _runtime_entry('prompt_transport').load()()


def normalize_model_spec(value, *, legacy=False, harness='codex', effort=None):
    return _runtime_entry('model_grammar').load()(value, legacy=legacy, harness=harness, effort=effort)


def apply_native_binding(backend, config, runtime):
    return _runtime_entry('native_binding').load()(backend, config, runtime)


def budgeted_rpc():
    return _runtime_entry('budgeted_rpc').load()()


def surface_harness_support():
    return _runtime_entry('surface_support').load()()


def standalone_service():
    return _runtime_entry('standalone_service').load()


def update_adapter():
    return _runtime_entry('update_adapter').load()


@lru_cache(maxsize=1)
def _extensions():
    document = _source_document()
    source = source_entries(document) if document else {}
    found = {}
    for ep in installed('harnesses', entry_points):
        if ep.name in source:
            continue
        if ep.name in found:
            # Never choose an external adapter based on installation order.
            found[ep.name] = None
        else:
            found[ep.name] = ep
    found.update({name: EntryPoint(name, value, GROUP) for name, value in source.items()})
    return found


@lru_cache(maxsize=None)
def get(name: str) -> HarnessAdapter | None:
    entries = _extensions()
    if name not in entries:
        return None
    ep = entries[name]
    if ep is None:
        raise CortexError('duplicate_harness', name, category='configuration')
    try:
        adapter = ep.load()
        if not callable(adapter.create):
            raise TypeError('create is not callable')
    except Exception as exc:
        raise CortexError('invalid_harness_adapter', name, category='configuration') from exc
    return adapter


async def fork_native(session: Session, point: ForkPoint, *, request_key: str,
                      lease_values: tuple[str, ...] = ()) -> str:
    adapter = get(session.harness)
    operation = getattr(adapter, 'fork', None)
    if operation is None:
        raise CortexError('fork_native_backend_unavailable', category='harness')
    return await operation(session, point, request_key=request_key, lease_values=lease_values)
