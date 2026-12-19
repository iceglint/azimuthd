"""Reusable original-source cache and bounded streamed media retrieval."""
from __future__ import annotations
import asyncio
from contextlib import asynccontextmanager,closing
from dataclasses import asdict
import fcntl
import json
import mimetypes
import os
import socket
from ipaddress import ip_address
from pathlib import Path
import sqlite3
import time
from urllib.parse import quote,urlsplit
import uuid
import httpx
from azimuthd.core.edge.ports.credentials import credentials
from azimuthd.core.edge.ports.contracts import CortexError, Part, Session, Target
from azimuthd.core.edge.ports.transport import invoke
from azimuthd.core.edge.ports.platform_registry import supports
@asynccontextmanager
async def file_lock(path):
    handle = os.fdopen(os.open(path, os.O_APPEND | os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o600), 'a')
    try:
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                await asyncio.sleep(.05)
        yield
    finally:
        handle.close()


def media_kind(reference):
    kind = reference.get('kind', '')
    mime = reference.get('mimetype') or reference.get('media_type') or ''
    if kind in {'voice', 'audio'} or mime.startswith('audio/'):
        return 'audio'
    if kind == 'image' or mime.startswith('image/'):
        return 'image'
    return 'file'


def existing_part(value, reference, *, complete=False, roots=None):
    if not isinstance(value, dict):
        return None
    # Use the original source path when available; a preview is only the native
    # input representation, never a replacement for its source archive.
    path = value.get('native_path') or value.get('local_path') or value.get('path') or value.get('audio_path')
    if not path:
        return None
    def allowed(raw):
        candidate = Path(raw)
        return (roots is None or any(candidate.resolve().is_relative_to(Path(root).resolve())
                                    for root in roots)) and candidate.is_file()
    if not allowed(path):
        return None
    if complete and value.get('bytes') is not None:
        original = value.get('local_path') or path
        if not allowed(original) or Path(original).stat().st_size != int(value['bytes']):
            return None
    return Part(media_kind({**reference, **value}), path=str(Path(path).resolve()) if roots is not None else str(path), name=value.get('name') or reference.get('name', ''),
                media_type=value.get('media_type') or value.get('mimetype') or reference.get('mimetype', ''))


class MediaAdapter:
    def __init__(self, platform, artifact_dir, *, config=None, slack=None, qq=None,
                 slack_token='', client=None, existing_lookup=None, qq_resolver=None):
        self.platform, self.directory, self.config = platform, Path(artifact_dir), config or {}
        self.slack, self.qq, self.slack_token = slack, qq, slack_token
        self.existing_lookup, self.qq_resolver = existing_lookup, qq_resolver
        self.own_client = client is None
        self.client = client or httpx.AsyncClient(timeout=60, trust_env=False, follow_redirects=True)
        self._owned_sources = []

    def _legacy_db_paths(self,session=None):
        result=[]
        for cfg in (self.config,session.config if session is not None else {}):
            result.extend(cfg.get('legacy_db_paths') or [])
            for key in ('legacy_db','legacy_db_path','state_db','legacy_source'):
                if cfg.get(key):result.append(cfg[key])
        return dict.fromkeys(str(p) for p in result)

    def local_roots(self, session):
        return (self.directory, *(Path(db).parent for db in self._legacy_db_paths(session)),
                *(self.config.get('existing_media_dirs') or ()))

    def trusted_download_origins(self):
        return ()

    async def _download_destination(self, raw_url):
        url = httpx.URL(raw_url)
        if url.scheme not in {'http', 'https'} or not url.host or url.userinfo:
            raise CortexError('media_url_unavailable', category='media', retryable=True)
        if not supports(self.platform, 'private_media_destination') or self._origin(url) in self.trusted_download_origins():
            return url, {}, {}
        # Resolve once and connect to an address that was checked, not a second
        # DNS answer. Preserve the original HTTP Host and TLS verification name.
        answers = await asyncio.get_running_loop().getaddrinfo(
            url.host, self._origin(url)[2], type=socket.SOCK_STREAM)
        addresses = [ip_address(answer[4][0]) for answer in answers]
        if not addresses or any(
            not address.is_global or address.is_multicast or
            (getattr(address, 'ipv4_mapped', None) is not None and not address.ipv4_mapped.is_global)
            for address in addresses
        ):
            raise CortexError('media_destination_forbidden', category='media')
        return url.copy_with(host=str(addresses[0])), {
            'Host': url.netloc.decode('ascii'), 'Connection': 'close',
        }, {'sni_hostname': url.host}

    @staticmethod
    def _origin(url):
        return url.scheme, url.host, url.port or (443 if url.scheme == 'https' else 80)

    async def _download(self, info, path, *, max_bytes=None):
        method, url = info.get('_request', ('GET', info.get('url', '')))
        limit = int(self.config.get('download_max_bytes', 64 * 1024 * 1024))
        max_bytes = min(limit, max_bytes) if max_bytes is not None else limit
        stall = float(self.config.get('download_stall_timeout_seconds', 60))
        total = float(self.config.get('download_timeout_seconds', 180))
        routing = self.config.get('file_fetching') or {}
        proxy = routing.get('fallback_proxy')
        loop = asyncio.get_running_loop()

        async def fetch(client, timeout):
            current, verb, payload = httpx.URL(url), method, info.get('_json')
            headers = {**(info.get('_headers') or {}), **self.download_headers(info),
                       'Accept-Encoding': 'identity'}
            async with asyncio.timeout(stall) as progress:
                for _ in range(21):
                    destination, extra_headers, extensions = await self._download_destination(current)
                    async with client.stream(
                        verb, destination, json=payload, headers={**headers, **extra_headers},
                        extensions=extensions, follow_redirects=False, timeout=timeout,
                    ) as response:
                        progress.reschedule(loop.time() + stall)
                        location = response.headers.get('location')
                        if response.is_redirect and location:
                            next_url = current.join(location)
                            if self._origin(next_url) != self._origin(current):
                                # Adapter credentials and a bridge request body
                                # belong to the original origin only.
                                headers = {'Accept-Encoding': 'identity'}
                                if verb != 'GET' and response.status_code in {307, 308}:
                                    raise CortexError('media_redirect_forbidden', category='media')
                            if response.status_code in {301, 302, 303} and verb != 'HEAD':
                                verb, payload = 'GET', None
                            current = next_url
                            continue
                        response.raise_for_status()
                        advertised = response.headers.get('content-length')
                        if advertised and int(advertised) > max_bytes:
                            raise CortexError('task_transfer_limit', category='resources')
                        if response.headers.get('content-encoding', 'identity').lower() != 'identity':
                            raise CortexError('media_encoding_unsupported', category='media')
                        size = 0
                        with path.open('wb') as output:
                            async for block in response.aiter_bytes():
                                progress.reschedule(loop.time() + stall)
                                size += len(block)
                                if size > max_bytes:
                                    raise CortexError('task_transfer_limit', category='resources')
                                output.write(block)
                        if advertised is not None and size != int(advertised):
                            raise CortexError('media_download_incomplete', category='media', retryable=True)
                        return size, response.headers.get('content-type', '').split(';', 1)[0]
            raise CortexError('media_redirect_limit', category='media')

        async with asyncio.timeout(total):
            try:
                timeout = httpx.Timeout(stall, connect=float(routing.get('direct_timeout_seconds', stall)))
                return await fetch(self.client, timeout)
            except (httpx.RequestError, TimeoutError):
                # Never let a proxy resolve an untrusted media hostname again.
                # SOCKS preserves the checked IP + separate TLS server name.
                if not proxy or (supports(self.platform, 'private_media_destination') and httpx.URL(proxy).scheme not in {'socks5', 'socks5h'}):
                    raise
                async with httpx.AsyncClient(proxy=proxy, timeout=stall, trust_env=False) as fallback:
                    return await fetch(fallback, stall)

    async def materialize(self, session, reference, raw=None, *, max_bytes=None):
        ref = dict(reference)
        if self.existing_lookup:
            candidate = await invoke(self.existing_lookup, session, ref)
            part = candidate if isinstance(candidate, Part) else existing_part(candidate, ref)
            if part and raw and raw.get('read'):
                part = existing_part(asdict(part), ref, roots=self.local_roots(session))
            if part:
                return part
        cached = await asyncio.to_thread(self._legacy_lookup, session, ref)
        if cached:
            return cached
        directory = self._identity(session, ref)
        if not directory.resolve().is_relative_to(self.directory.resolve()):
            raise CortexError('media_cache_path_forbidden', category='media')
        directory.mkdir(parents=True, exist_ok=True)
        async with file_lock(directory / 'fetch.lock'):
            index = directory / 'result.json'
            if index.is_file() and index.resolve().is_relative_to(directory.resolve()):
                result = json.loads(index.read_text())
                part = existing_part(result, ref, complete=True, roots=(directory,))
                if part:
                    return part
            info = await self.resolve(session,ref)
            local_info = info.get('local_audio') or info
            if isinstance(local_info, str):
                local_info = {'path': local_info}
            local = existing_part(local_info, info, roots=self.local_roots(session))
            if local:
                return local
            temp = directory / ('.download-' + uuid.uuid4().hex)
            try:
                size, mime = await self._download(info, temp, max_bytes=max_bytes)
                kind = media_kind({**info, 'media_type': mime})
                name = str(info.get('name') or ref.get('name') or 'media').replace('\\', '/').rsplit('/', 1)[-1]
                suffix = Path(name).suffix or mimetypes.guess_extension(mime) or ''
                target = directory / ('original' + suffix)
                os.replace(temp, target)
                result = {'path': str(target), 'name': name, 'bytes': size, 'kind': kind,
                          'media_type': mime, 'retention': 'long_term' if kind == 'audio' else 'consumer_owned',
                          'completed': time.time()}
                pending = directory / ('.result-' + uuid.uuid4().hex)
                try:
                    pending.write_text(json.dumps(result, ensure_ascii=False))
                    os.replace(pending, index)
                finally:
                    pending.unlink(missing_ok=True)
                return Part(kind, path=str(target), name=name, media_type=mime)
            finally:
                temp.unlink(missing_ok=True)


    async def prepare(self,session,references,raw=None):
        remaining=session.config.get('download_limit_bytes',session.config.get('transfer_limit_bytes'))
        known=set(session.config.get('known_transfer_paths',[]));result=[]
        for ref in references:
            part=await self.materialize(session,ref,raw,max_bytes=remaining)
            path=str(Path(part.path).resolve())
            if path not in known and remaining is not None:
                remaining-=Path(part.path).stat().st_size
                if remaining<0:raise CortexError('task_transfer_limit',category='resources')
            known.add(path);result.append(part)
        return tuple(result)

    async def read(self,target,reference,*,session=None):
        if target.platform!=self.platform:raise CortexError('media_platform_target_mismatch',category='configuration')
        session=session or Session('media-read',target,str(self.directory))
        refs=await self.references(session,reference)
        if not refs:raise CortexError('media_reference_not_found',category='media')
        parts=await self.prepare(session,refs,{'read':True})
        return {'parts':[asdict(p) for p in parts],'paths':[p.path for p in parts],
            'source':self.platform,'voice_retention':'long_term'}

    def download_headers(self,info):return {}
    def get_callback(self):
        return self.read

    def release(self, paths):
        """Caller proves no active consumer before releasing owned non-voice data.

        Existing-source files and long-term voice are untouched. No age-based
        deletion or global quota is inferred from a completed model turn.
        """
        released = []
        root = self.directory.resolve()
        for raw in paths:
            path = Path(raw)
            if not path.resolve().is_relative_to(root):
                continue
            index = path.parent / 'result.json'
            if not index.is_file():
                continue
            value = json.loads(index.read_text())
            if media_kind(value) == 'audio' or value.get('path') != str(path):
                continue
            path.unlink(missing_ok=True); index.unlink(missing_ok=True)
            (path.parent / 'fetch.lock').unlink(missing_ok=True)
            try:
                path.parent.rmdir()
            except OSError:
                pass
            released.append(str(path))
        return released

    async def close(self):
        if self.own_client:
            await self.client.aclose()
        for source in self._owned_sources:
            await source.close()
