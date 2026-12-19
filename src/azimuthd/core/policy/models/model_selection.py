"""Core-facing model catalog and binding port.

The packaged driver registry supplies the existing provider policy. Core and
Surfaces depend on the port's operation names, not the provider implementation.
"""
from __future__ import annotations

from azimuthd.core.edge.ports.harness_registry import model_policy as _policy
from azimuthd.core.policy.models.model_roles import choice_spec


def _match_dsh_model(token):
    return _policy()._match_dsh_model(token)


def apply_choice(session, route, *, bind=False):
    return _policy().apply_choice(session, route, bind=bind)


async def apply_spawn_effort(store, session, choice, effort, *, model=None, catalog=None):
    return await _policy().apply_spawn_effort(store, session, choice, effort, model=model, catalog=catalog)


def baseline(base):
    return _policy().baseline(base)


def bind_choice(session, route, *, pinned=False):
    return _policy().bind_choice(session, route, pinned=pinned)


async def catalogs(session, *, store=None, include_efforts=False, harness=None):
    return await _policy().catalogs(session, store=store, include_efforts=include_efforts, harness=harness)


def channel_base(store, session, target):
    return _policy().channel_base(store, session, target)


def default_choice(store, base, target):
    return _policy().default_choice(store, base, target)


def default_harness_choice(store, session, target, harness):
    return _policy().default_harness_choice(store, session, target, harness)


def dialogue_choice(store, session):
    return _policy().dialogue_choice(store, session)


def dsh_catalog():
    return _policy().dsh_catalog()


def catalog_control(value):
    return _policy().catalog_control(value)


def local_control_catalog():
    return _policy().local_control_catalog()


def direct_control_choice(value, requested_model):
    return _policy().direct_control_choice(value, requested_model)


def explicit_alias_control(value):
    return _policy().explicit_alias_control(value)


def fetch_provider_model_items(cfg, env, spec, *, timeout=10):
    return _policy().fetch_provider_model_items(cfg, env, spec, timeout=timeout)


def gemini_api_hint(aliases):
    return _policy().gemini_api_hint(aliases)


def gemini_api_token(value):
    return _policy().gemini_api_token(value)


def is_direct_claude_choice(value):
    return _policy().is_direct_claude_choice(value)


def is_direct_dsh_choice(value):
    return _policy().is_direct_dsh_choice(value)


def legacy_binding(session):
    return _policy().legacy_binding(session)


def model_effort_matches(requested, choices):
    return _policy().model_effort_matches(requested, choices)


def model_matches(requested, choices):
    return _policy().model_matches(requested, choices)


def model_shorthands(choices):
    return _policy().model_shorthands(choices)


def normalize_effort(effort):
    return _policy().normalize_effort(effort)


def opencode_choice(token, choices):
    return _policy().opencode_choice(token, choices)


def opencode_selector(route):
    return _policy().opencode_selector(route)


async def read_catalog(session, injected, *, store=None, include_efforts=False, harness=None):
    return await _policy().read_catalog(session, injected, store=store, include_efforts=include_efforts, harness=harness)


def refresh_model(store, session, *, new=False, override=None, reset=False):
    return _policy().refresh_model(store, session, new=new, override=override, reset=reset)


def repair_retired_choice(store, session):
    return _policy().repair_retired_choice(store, session)


def resolve_source_model_choice(store, base):
    return _policy().resolve_source_model_choice(store, base)


async def resolve_spawn_choice(store, session, *, target=None, model=None, harness=None, effort=None, catalog=None, implicit_choice=None):
    return await _policy().resolve_spawn_choice(store, session, target=target, model=model, harness=harness, effort=effort, catalog=catalog, implicit_choice=implicit_choice)


def restricted_model_scope(session):
    return _policy().restricted_model_scope(session)


def retired_choice_replacement(session):
    return _policy().retired_choice_replacement(session)


def route_backend_label(route):
    return _policy().route_backend_label(route)


_CONSTANTS = ('CLAUDE_MODEL_NAME', 'DSH_MODELS', 'GEMINI_API', 'MODEL_NAME', 'SUPPORTED_HARNESSES')


def __getattr__(name):
    if name in _CONSTANTS:
        return getattr(_policy(), name)
    raise AttributeError(name)


async def validate_requested_choice(store, session, choice, catalog):
    return await _policy().validate_requested_choice(store, session, choice, catalog)


async def resolve_spawn_model_request(store, session, request, selected, catalog):
    return await _policy().resolve_spawn_model_request(store, session, request, selected, catalog)
