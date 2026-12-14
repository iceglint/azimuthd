"""Encoding and opaque IDs shared by the Store and adapter contracts."""
import json
import uuid


def uid():
    return uuid.uuid4().hex


def dumps(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))
