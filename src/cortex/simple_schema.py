"""Fast path for field declarations; defer other schemas to Draft 2020-12.

Unsupported or ambiguous schema shapes never pass through the fast path.
The caller's normal validator owns format, reference and dialect semantics.
"""
from functools import lru_cache
import json


_TYPES = {'object': dict, 'array': list, 'string': str, 'boolean': bool, 'null': type(None)}


def _number(value):
    return type(value) in (int, float)


def _supported(schema):
    if type(schema) is bool:
        return True
    if type(schema) is not dict:
        return False
    kind = schema.get('type')
    if not isinstance(kind, str):
        return not schema
    options = {
        'object': {'properties', 'required', 'additionalProperties'},
        'array': {'items'},
        'integer': {'minimum', 'maximum'},
        'number': {'minimum', 'maximum'},
        'string': {'minLength', 'maxLength'},
        'boolean': set(),
        'null': set(),
    }
    if kind not in options or schema.keys() - (options[kind] | {'type'}):
        return False
    if kind == 'object':
        properties, required = schema.get('properties', {}), schema.get('required', [])
        return (type(properties) is dict and all(type(k) is str and _supported(v) for k, v in properties.items())
                and type(required) is list and all(type(k) is str for k in required)
                and len(set(required)) == len(required) and _supported(schema.get('additionalProperties', True)))
    if kind == 'array':
        return _supported(schema.get('items', True))
    if kind == 'string':
        return all(type(schema[k]) is int and schema[k] >= 0 for k in ('minLength', 'maxLength') if k in schema)
    if kind in ('integer', 'number'):
        return all(_number(schema[k]) for k in ('minimum', 'maximum') if k in schema)
    return True


def _accept(schema, value):
    if type(schema) is bool:
        return schema
    if not schema:
        return True
    kind = schema['type']
    if kind in ('integer', 'number'):
        return (_number(value) and (kind == 'number' or type(value) is int or value.is_integer())
                and ('minimum' not in schema or not value < schema['minimum'])
                and ('maximum' not in schema or not value > schema['maximum']))
    if not isinstance(value, _TYPES[kind]):
        return False
    if kind == 'object':
        properties = schema.get('properties', {})
        return (all(key in value for key in schema.get('required', ()))
                and all(_accept(properties.get(key, schema.get('additionalProperties', True)), item)
                        for key, item in value.items()))
    if kind == 'array':
        return all(_accept(schema.get('items', True), item) for item in value)
    if kind == 'string':
        return schema.get('minLength', 0) <= len(value) <= schema.get('maxLength', len(value))
    return True


@lru_cache(maxsize=128)
def _known(encoded):
    return _supported(json.loads(encoded))


def supports(schema):
    try:
        return _known(json.dumps(schema, sort_keys=True, allow_nan=False))
    except (TypeError, ValueError):
        return False


class FieldValidator:
    def __init__(self, schema, *, local_refs_only=False):
        self.schema = schema
        self.fallback = None
        if not supports(schema):
            from jsonschema import Draft202012Validator
            Draft202012Validator.check_schema(schema)
            if local_refs_only:
                from referencing import Registry
                self.fallback = Draft202012Validator(schema, registry=Registry())
            else:
                self.fallback = Draft202012Validator(schema)

    def is_valid(self, value):
        return self.fallback.is_valid(value) if self.fallback is not None else _accept(self.schema, value)
