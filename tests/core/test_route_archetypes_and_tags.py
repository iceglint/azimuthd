import pytest

from azimuthd.core.policy.routes.route_view import RouteView
from azimuthd.core.capabilities.plugins.plugins.registry import Registry
from test_plugins_sdk import compiled
from azimuthd.core.capabilities.plugins.plugins.manifest import Manifest
from azimuthd.surfaces.qq.product.route_policy import declared_access


def test_binding_and_chain():
    doc = {'archetypes': {'base': {'trust_tier': 'private', 'tags': ['Foo','foo']},
                          'child': {'extends':'base', 'turn_diff': True}},
           'platforms': {'slack': {'channels': {'A': {'archetype':'child', 'trust_tier': None}}}}}
    route = RouteView.compile(doc).route('slack','A')
    assert route['access'] == 'public' and route['tags'] == ['foo'] and route['field_origins']['turn_diff'] == 'archetype:child'
    assert RouteView.compile(doc, root={'route_trust_bindings':{'slack:A':'semi_public'}}).route('slack','A')['access'] == 'semi_public'
    doc['archetypes']['base']['extends'] = 'child'
    with pytest.raises(ValueError):
        RouteView.compile(doc)


def test_operation_floor():
    plugin = Manifest(name='tool', command='tool', access='scoped',
                      operations={'get': {'subcommand': 'get', 'access': 'private'}})
    registry = Registry([plugin])
    inventory = {'plugins': {'tool:get'}}
    high = compiled('private', **inventory)
    restricted_room = compiled('semi_public', **inventory, actor='slack:member')
    narrowed = compiled('private', **inventory, exposure={'plugins': {'remove': ['tool:get']}})
    outside = compiled('public', **inventory, exposure={'plugins': ['tool:get']})
    assert registry.authorize('tool', ['get'], grant=high) is plugin
    for grant in (restricted_room, narrowed, outside):
        with pytest.raises(PermissionError):
            registry.authorize('tool', ['get'], grant=grant)


def test_preset_independent():
    assert declared_access({'preset':'az_like'}, {'access':'private'}) == 'private'
    assert declared_access({'preset':'az_like'}, {}) is None


def test_qq_explicit_private_preset_and_legacy(tmp_path):
    from azimuthd.surfaces.qq.product.configuration import normalize_route
    from azimuthd.surfaces.qq.product.route_policy import materialize_legacy
    entry = dict(preset='az_like',access='private',workspace=str(tmp_path))
    route = normalize_route('123',entry,{}, {},strict=False)
    assert route['access'] == 'private' and 'public_owner_model_switch' not in route
    old = dict(preset='az_like')
    materialize_legacy(old,True)
    assert old['access'] == 'public'
