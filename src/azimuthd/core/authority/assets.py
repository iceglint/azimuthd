"""Logical assets: routing by namespace, authorization by the bound turn grant."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
import re
from typing import BinaryIO, ContextManager, Iterable, Mapping, Protocol
from urllib.parse import quote, unquote

from azimuthd.core.authority.grant import Audience, TurnGrant
from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.edge.ports.media_errors import FileError

SCHEME = 'asset://'
_NAMESPACE = re.compile(r'[A-Za-z0-9_-][A-Za-z0-9_.-]*')
_HANDLE = re.compile(r'asset://([^/@?#]+)/([^/@?#]+)(?:@([^/@?#]+))?')
_MIME = re.compile(r'[A-Za-z0-9!#$&^_.+-]+/[A-Za-z0-9!#$&^_.+-]+')


def _component(value: str) -> bool:
    return (bool(value) and value not in {'.', '..'}
            and not any(c in '/\\' or ord(c) < 32 or ord(c) == 127 for c in value))


def _decode(value: str) -> str:
    if re.search(r'%(?![a-fA-F0-9]{2})', value):
        raise FileError('invalid_asset_handle')
    try:
        return unquote(value, errors='strict')
    except UnicodeError:
        raise FileError('invalid_asset_handle') from None


@dataclass(frozen=True, slots=True)
class AssetRef:
    namespace: str
    id: str
    version: str | None = None

    def __post_init__(self):
        if not (_NAMESPACE.fullmatch(self.namespace) and _component(self.id)
                and (self.version is None or _component(self.version))):
            raise FileError('invalid_asset_handle')

    @classmethod
    def parse(cls, handle: str) -> AssetRef:
        if not isinstance(handle, str) or not (match := _HANDLE.fullmatch(handle)):
            raise FileError('invalid_asset_handle')
        return cls(match[1], _decode(match[2]), _decode(match[3]) if match[3] else None)

    def __str__(self) -> str:
        version = '@' + quote(self.version, safe='') if self.version is not None else ''
        return f'{SCHEME}{self.namespace}/{quote(self.id, safe="")}{version}'


@dataclass(frozen=True, slots=True)
class AssetInfo:
    ref: AssetRef
    display_name: str
    media_type: str
    size_bytes: int
    description: str = ''

    def __post_init__(self):
        if (not _component(self.display_name) or not _MIME.fullmatch(self.media_type)
                or not isinstance(self.description, str)
                or type(self.size_bytes) is not int or self.size_bytes < 0):
            raise FileError('invalid_asset_metadata', 502)

    def to_dict(self) -> dict:
        return {'handle': str(self.ref), 'version': self.ref.version,
                'display_name': self.display_name, 'media_type': self.media_type,
                'size_bytes': self.size_bytes,
                **({'description': self.description} if self.description else {})}


@dataclass(frozen=True, slots=True)
class AssetStream:
    info: AssetInfo
    stream: BinaryIO

    def chunks(self, size: int = 65536):
        remaining = self.info.size_bytes
        while remaining:
            chunk = self.stream.read(min(remaining, size))
            if not chunk or len(chunk) > min(remaining, size):
                raise FileError('asset_stream_length_changed', 502)
            remaining -= len(chunk)
            yield chunk


@dataclass(frozen=True, slots=True)
class AssetIssue:
    namespace: str
    source: AssetRef
    source_field: str
    target_field: str
    ttl: int | None = None


class AssetProvider(Protocol):
    """A backend opens the version for the supplied field or refuses.

    Issued objects must be invisible outside their target and after revocation.
    The field comes from the trusted host, never an unvalidated request field.
    """

    def list(self, namespace: str, *, field: str) -> Iterable[AssetInfo]: ...
    def stat(self, ref: AssetRef, *, field: str) -> AssetInfo: ...
    def open_stream(self, ref: AssetRef, *, field: str) -> ContextManager[AssetStream]: ...


class AssetIssuer(Protocol):
    """An optional backend owns publication, expiration and revocation state."""

    def issue(self, request: AssetIssue, content: AssetStream) -> AssetRef: ...
    def revoke(self, ref: AssetRef, *, field: str) -> None: ...


class AssetService:
    """No catalog-specific subjects or per-item authorization state in Core."""

    def __init__(self, providers: Mapping[str, AssetProvider] | None = None,
                 issuers: Mapping[str, AssetIssuer] | None = None):
        self._providers = dict(providers or {})
        self._issuers = dict(issuers or {})
        for namespace in self._providers:
            AssetRef(namespace, 'config')
        if not self._issuers.keys() <= self._providers.keys():
            raise ValueError('asset issuers require a provider in the same namespace')

    @classmethod
    def from_config(cls, config, *, providers=None, issuers=None):
        from azimuthd.core.authority.assets_local import LocalCatalogAssetProvider
        directories = config.get('asset_catalogs', {})
        if not isinstance(directories, Mapping):
            raise ValueError('asset_catalogs must map namespaces to directories')
        descriptions = config.get('asset_descriptions', {})
        if not isinstance(descriptions, Mapping) or descriptions.keys() - directories.keys():
            raise ValueError('asset_descriptions must refer to local catalogs')
        local = {name: LocalCatalogAssetProvider(name, Path(root), descriptions=descriptions.get(name, {}))
                 for name, root in directories.items()}
        remote, publisher = {}, {}
        if 'core.assets' in config.get('extensions', {}):
            from azimuthd.core.capabilities.plugins.extensions import component, hook
            module = component(config, 'core.assets')
            remote, publisher = hook(module, 'core.assets', 'asset_backends')(config)
        return cls(_merge(local, remote, providers or {}), _merge(publisher, issuers or {}))

    def search(self, grant: TurnGrant, field: str, query: str = '') -> list[dict]:
        if not isinstance(query, str):
            raise FileError('invalid_asset_query')
        self._require_target(grant, field)
        folded = query.casefold()
        items = []
        for namespace, provider in self._providers.items():
            if not grant.allows_asset(namespace):
                continue
            for info in provider.list(namespace, field=field):
                if info.ref.namespace != namespace:
                    raise FileError('invalid_asset_metadata', 502)
                if any(folded in value.casefold() for value in (str(info.ref), info.display_name, info.description)):
                    items.append(info.to_dict())
        return items

    def stat(self, grant: TurnGrant, field: str, handle: str) -> AssetInfo:
        ref = AssetRef.parse(handle)
        provider = self._provider(grant, field, ref)
        return self._checked_info(ref, provider.stat(ref, field=field))

    @contextmanager
    def open_stream(self, grant: TurnGrant, field: str, handle: str):
        ref = AssetRef.parse(handle)
        provider = self._provider(grant, field, ref)
        with provider.open_stream(ref, field=field) as opened:
            self._checked_info(ref, opened.info)
            yield opened

    def prepare(self, grant: TurnGrant, field: str, parts: Iterable[Part]) -> tuple[Part, ...]:
        """Pin versions without snapshots; retries still reopen through the provider."""
        seen = {}

        def metadata(path):
            if not isinstance(path, str) or not path.startswith(SCHEME):
                return {}
            if path not in seen:
                info = self.stat(grant, field, path)
                seen[path] = dict(path=str(info.ref), name=info.display_name, media_type=info.media_type)
            return seen[path]

        return tuple(
            replace(part, **metadata(part.path),
                    files=tuple({**f, **metadata(f.get('path'))} if isinstance(f, dict) else f
                                for f in part.files))
            if part.kind != 'diff' else part
            for part in parts
        )

    def issue(self, grant: TurnGrant, source_field: str, *, namespace: str,
              source: str, target_field: str, ttl: int | None = None) -> AssetRef:
        self._manage(grant, 'assets.issue', source_field, target_field, namespace)
        if ttl is not None and (type(ttl) is not int or ttl <= 0):
            raise FileError('invalid_asset_ttl')
        issuer = self._issuer(namespace)
        with self.open_stream(grant, source_field, source) as content:
            request = AssetIssue(namespace, content.info.ref, source_field, target_field, ttl)
            result = issuer.issue(request, content)
        if not isinstance(result, AssetRef) or result.namespace != namespace:
            raise FileError('invalid_issued_asset', 502)
        return result

    def revoke(self, grant: TurnGrant, source_field: str, *, handle: str, target_field: str) -> None:
        ref = AssetRef.parse(handle)
        self._manage(grant, 'assets.revoke', source_field, target_field, ref.namespace)
        self._issuer(ref.namespace).revoke(ref, field=target_field)

    def _manage(self, grant, action, source, target, namespace):
        if (not source or not target or grant.audience == Audience.PUBLIC or not grant.allows_target(source)
                or not grant.allows(action, target) or not grant.allows_asset(namespace)):
            raise FileError('asset_denied', 403)

    def _issuer(self, namespace):
        if namespace not in self._issuers:
            raise FileError('asset_issuer_unavailable', 404)
        return self._issuers[namespace]

    def _provider(self, grant, field, ref):
        self._require_target(grant, field)
        if not grant.allows_asset(ref.namespace):
            raise FileError('asset_denied', 403)
        if ref.namespace not in self._providers:
            raise FileError('asset_not_found', 404)
        return self._providers[ref.namespace]

    @staticmethod
    def _require_target(grant, field):
        if not field or not grant.allows_target(field):
            raise FileError('asset_denied', 403)

    @staticmethod
    def _checked_info(ref, info):
        if (info.ref.namespace != ref.namespace or info.ref.id != ref.id
                or (ref.version is not None and info.ref.version != ref.version)):
            raise FileError('asset_version_unavailable', 404)
        return info


def _merge(*bindings):
    result = {}
    for mapping in bindings:
        if not isinstance(mapping, Mapping) or result.keys() & mapping.keys():
            raise ValueError('asset backends must have unique namespace bindings')
        result.update(mapping)
    return result
