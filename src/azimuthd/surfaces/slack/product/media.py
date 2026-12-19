from contextlib import closing
import json
import re
from pathlib import Path
import sqlite3
from urllib.parse import quote
import httpx
from azimuthd.core.edge.ports.contracts import CortexError, Part
from azimuthd.core.edge.ports.transport import invoke
from azimuthd.core.capabilities.media.media import MediaAdapter as BaseMedia, credentials, existing_part, media_kind
from azimuthd.surfaces.slack.transport.file_transport import file_share_buckets
from azimuthd.surfaces.slack.transport.web_transport import SlackHTTP

class MediaAdapter(BaseMedia):
    @classmethod
    def from_config(cls,cfg,*,artifact_dir):
        cfg=dict(cfg);source=cfg.get('config_file') or cfg.get('legacy_config')
        if source and Path(source).is_file():cfg={**json.loads(Path(source).read_text()),**cfg}
        token=credentials(cfg.get('credential_file')).get('SLACK_BOT_TOKEN','')
        slack=SlackHTTP(token,base_url=cfg.get('base_url','https://slack.com/api'),proxy=cfg.get('proxy'))
        result=cls('slack',artifact_dir,config=cfg,slack=slack,slack_token=token)
        result._owned_sources=[slack];return result
    def _identity(self,session,ref):
        identity=ref.get('file_id') or ref.get('id')
        if not identity:raise CortexError('media_reference_incomplete',category='media')
        scope=ref.get('team_id') or self.config.get('team_id') or 'current-workspace'
        return self.directory/'slack'/quote(str(scope),safe='').replace('.','%2E')/quote(str(identity),safe='').replace('.','%2E')
    def download_headers(self,info):return {'Authorization':'Bearer '+self.slack_token} if self.slack_token else {}
    async def resolve(self,session,ref):return await self._slack_info(ref)
    async def references(self,session,reference):
        if not isinstance(reference, str) or not re.fullmatch(r'[A-Za-z0-9]+', reference):
            raise CortexError('invalid_media_reference', category='media', retryable=False)
        raw = await self._file_info(reference)
        channels = {channel for bucket in file_share_buckets(raw) for channel in bucket}
        for field in ('channels', 'groups', 'ims'):
            channels.update(raw.get(field) or ())
        if session.target.channel not in channels:
            raise CortexError('slack_media_not_found', category='media')
        return ({'file_id': reference, '_verified_slack_info': raw},)
    def _legacy_image_roots(self, session):
        roots = list(self.config.get('existing_media_dirs') or ())
        if self.config.get('image_inputs_dir'):
            roots.append(self.config['image_inputs_dir'])
        roots.extend(Path(db).parent / 'image-inputs' for db in self._legacy_db_paths(session))
        return tuple(dict.fromkeys(map(Path, roots)))

    def local_roots(self, session):
        # Input audio lives in the shared inbound-media cache. The legacy
        # transcription worker stages bytes in an ephemeral directory and
        # persists results, not a reusable temporary root.
        return (self.directory, *self._legacy_image_roots(session))

    def _legacy_lookup(self,session,ref):
        roots = self.local_roots(session)
        local = ref.get('local_audio')
        if isinstance(local, str):
            local = {'path': local}
        candidate = existing_part(local or ref, ref, roots=roots)
        if candidate:
            return candidate
        team=str(ref.get('team_id') or self.config.get('team_id') or '');fid=str(ref.get('file_id') or '')
        if not re.fullmatch(r'[A-Za-z0-9]*', team) or not re.fullmatch(r'[A-Za-z0-9]+', fid):
            return None
        for root in self._legacy_image_roots(session):
            path=Path(root)/'files'/team/fid/'result.json'
            if path.is_file() and path.resolve().is_relative_to(Path(root).resolve()):
                value=json.loads(path.read_text());candidate=existing_part(value,ref,complete=True,roots=(Path(root)/'files'/team/fid,))
                if value.get('status')=='ok' and candidate:return candidate
        for path in self._legacy_db_paths(session):
            if not Path(path).is_file():continue
            with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)) as db:
                if 'audio_results' in {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")} and ref.get('source_event_id'):
                    row=db.execute('SELECT result FROM audio_results WHERE event_id=? AND file_id=?',(ref['source_event_id'],ref.get('file_id'))).fetchone()
                    candidate=existing_part(json.loads(row[0]),ref,roots=roots) if row else None
                    if candidate:return candidate
        return None
    async def _file_info(self, file_id):
        if self.slack is None:
            raise CortexError('slack_media_transport_unavailable', category='configuration')
        if callable(self.slack):
            response = await invoke(self.slack, 'files.info', file=file_id)
        else:
            response = await invoke(self.slack.files_info, file=file_id)
        info = response.get('file')
        if not isinstance(info, dict):
            raise CortexError('slack_media_not_found', category='media', retryable=True)
        return info

    async def _slack_info(self, ref):
        info = ref.get('_verified_slack_info') or await self._file_info(ref.get('file_id') or ref.get('id'))
        return {**ref, **{k: info[k] for k in ('name', 'mimetype', 'size') if k in info},
                'url': info.get('url_private_download') or info.get('url_private') or ''}
