"""Core-owned archive worker. No dependency on an Agent completion callback."""
import asyncio
from dataclasses import replace
import logging
from pathlib import Path
import re
import time

from azimuthd.core.edge.ports.components import load
from azimuthd.core.edge.ports.harness_registry import managed_audio, runtime_credentials, voice_runtime
from azimuthd.core.policy.routes.route_view import AUDIENCES, configured_field_access, migrate_route_access
from azimuthd.core.policy.routes.routes import sync_preferred_agy_account
from . import archive

log = logging.getLogger(__name__)


class VoiceArchive:
    def __init__(self, store, config, routes=None, media_reader=None):
        self.store, self.config = store, config
        self.routes, self.media_reader = routes, media_reader
        self.database = store.path

    async def run(self):
        ready = False
        while True:
            try:
                if not ready:
                    await asyncio.to_thread(archive.install, self.database)
                    ready = True
                delay = await self.once()
            except Exception as exc:
                log.warning('Voice archive sweep will retry (%s)', type(exc).__name__)
                delay = 10
            await asyncio.sleep(delay)

    async def once(self):
        work = await asyncio.to_thread(archive.next_recording, self.database)
        if not work:
            return 4
        recording, sid, audience = work
        async with recording.lock(self.database):
            previous = await asyncio.to_thread(archive.cached, self.database, recording)
            if previous and (previous['status'] in ('ok', 'no_speech') or previous['retry_at'] > time.time()):
                return 0
            if not archive.current(self.store.db, recording):
                return 0
            try:
                session = self._session(sid, audience)
                text, source, engine = await self._recognize(
                    session, recording, after_timeout=bool(previous and previous['error'] == 'voice_timeout'))
                if not isinstance(text, str) or not text.strip():
                    raise ValueError('voice_empty_response')
            except Exception as exc:
                code = str(exc) if re.fullmatch('voice_[a-z0-9_]+', str(exc)) else type(exc).__name__
                if code == 'voice_no_speech':
                    await asyncio.to_thread(archive.save, self.database, recording, 'no_speech')
                else:
                    attempts = previous['attempts'] if previous else 0
                    pause = min(3600, 30 * 2 ** min(attempts, 7))
                    capacity = code == 'voice_provider_capacity'
                    await asyncio.to_thread(archive.save, self.database, recording, 'failed',
                                            error=code, delay=max(pause, 300) if capacity else pause)
                    log.warning('Voice archive deferred (%s)', code)
                    if capacity:
                        return 60
            else:
                await asyncio.to_thread(archive.save, self.database, recording, 'ok',
                                        text=text, source=source, engine=engine)
        return .25

    def _session(self, sid, audience):
        session = self.store.session(sid)
        cfg = {key: self.config[key] for key in (
            'state_dir', 'data_dir', 'harnesses', 'agy_cli_dir', 'agy_home', 'agy_executable',
            'agy_accounts_file', 'voice_model', 'voice_timeout') if key in self.config}
        cfg.update(session.config, core_db=str(self.database))
        migrate_route_access(cfg)
        scope = configured_field_access(cfg)
        if audience in AUDIENCES:
            scope = min(scope, audience, key=AUDIENCES.index)
        if self.routes is not None:
            target = session.target
            route = self.routes.route(target.platform, target.channel)
            if self.routes.last_error or not route or not route.get('enabled', True) or route.get('archive_only'):
                raise PermissionError('voice_route_unavailable')
            policy = self.routes.session_policy(target.platform, target.channel)
            sync_preferred_agy_account(cfg, policy)
            scope = min(scope, configured_field_access(policy), configured_field_access(route), key=AUDIENCES.index)
        cfg['access'] = scope
        if audience in ('public', 'semi_public', 'restricted'):
            cfg['isolated_context'] = True
        cfg['providers'] = runtime_credentials().definitions(self.config if 'providers' in self.config else cfg)
        local = cfg.get('voice') or {}
        host = self.config.get('voice') or {}
        for voice in (host, local):
            if voice.get('provider', 'auto') not in ('auto', 'agy'):
                raise PermissionError('voice_subscription_unavailable')
        cfg['voice'] = {**local, **host}
        if local.get('provider', 'auto') != 'auto':
            cfg['voice']['provider'] = local['provider']
        return replace(session, config=cfg)

    async def _recognize(self, session, recording, *, after_timeout=False):
        reader = session.config.get('voice_cache_reader')
        if reader:
            cached = await asyncio.to_thread(load(reader), session, recording.item_id,
                                             recording.ordinal, recording.path)
            if cached and cached.strip():
                return cached, 'platform', 'cache'
        if not archive.current(self.store.db, recording):
            raise PermissionError('voice_source_changed')
        path = await self._source(session, recording)
        if not archive.current(self.store.db, recording):
            raise PermissionError('voice_source_changed')
        narrowed = ('restricted' if session.config.get('isolated_context') and session.config.get('access') == 'private'
                    else session.config.get('access'))
        session = self._session(session.session_id, narrowed)
        # Backoff alone repeats the same cutoff for a slow but healthy clip.
        # Only change this attempt's private copy; respect explicit deadlines.
        voice = session.config['voice']
        if after_timeout and 'timeout' not in voice and 'voice_timeout' not in session.config:
            budget = await asyncio.to_thread(voice_runtime().transcription.recording_playback_budget, path)
            voice['timeout'] = 2 * budget
        plan = managed_audio(session, session.harness, subscription_only=True, retry_transient=0)
        text = await plan.recognizer.transcribe(path)
        return text, 'asr', plan.recognizer.last_backend

    async def _source(self, session, recording):
        for value in (recording.transport, recording.path):
            path = Path(value)
            if path.is_absolute() and path.is_file() and path.stat().st_size:
                return path
        if recording.reference and self.media_reader:
            # Reuse the Surface's existing same-conversation reference checks.
            media = await self.media_reader(session, recording.reference)
            for part in media['parts']:
                if part['kind'] == 'audio':
                    return Path(part['path'])
        raise FileNotFoundError('voice_source_missing')
