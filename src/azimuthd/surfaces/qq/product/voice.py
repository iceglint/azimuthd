"""Retained input transcripts and pointer-only shared voice writeback."""
from azimuthd.surfaces.qq.gateway.protocol.history_protocol import ID_CURSOR, LEGACY_NAMESPACE
import asyncio
from contextlib import closing
from dataclasses import asdict
import json
from pathlib import Path
import sqlite3
import time

from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.edge.ports.surface_history import input_material
from azimuthd.core.custody.inbox.surface_ledger import clear_confirmed_projection, refresh_source_projection, source_projection, source_projections
from azimuthd.core.runtime.sessions.store_queries import input_content, record_input_material

PREFIX='[成功语音转写]\n'
QUEUE='cortex_qq.voice'


def available(session,item_id,ordinal,path):
    row=input_content(session.config['core_db'], item_id)
    if not row:return None
    parts=json.loads(row[0]);context=json.loads(row[1] or '{}')
    entry=next((e for e in [*context.get('prepared_audio',[]),*context.get('historical_audio',[])] if e['ordinal']==ordinal),None)
    if entry:
        text=parts[entry['part_index']]['text']
        if text.startswith(PREFIX):return text[len(PREFIX):]
    return None


def record(session,item_id,ordinal,path,text,*,backend='native',reference=None):
    def transform(parts, context):
        entries=context.setdefault('historical_audio' if reference else 'prepared_audio',[])
        context.setdefault('origin_source',session.config.get('archive_source') or session.config.get('legacy_source'))
        if any(e['ordinal']==ordinal for e in entries):return False, None
        from azimuthd.surfaces.qq.gateway.protocol.attachments import history_media_references
        refs=[ref for ref in history_media_references({'metadata':context.get('metadata',{})}) if ref.get('kind') in {'voice','audio'}]
        index=int(reference['media_index']) if reference else int(refs[ordinal]['index']) if ordinal<len(refs) else ordinal+1
        entry={'ordinal':ordinal,'part_index':len(parts),'media_index':index,'engine':'deepseek-asr' if backend=='deepseek' else backend,'status':'ok' if text.strip() else 'no_speech'}
        if reference:entry['reference']=reference
        parts.append(asdict(Part('text',text=PREFIX+text,source=('history-audio:' if reference else 'audio:')+item_id+':'+str(ordinal))))
        entries.append(entry)
        pointer=None
        if context.get('source_message_id') or reference:
            key=json.dumps([item_id,ordinal],separators=(',',':'))
            pointer=(QUEUE, 'voice-pending', key, json.dumps({'item_id':item_id,'ordinal':ordinal},separators=(',',':')))
        return True, pointer
    record_input_material(session.config['core_db'], item_id, transform)


def material(db,item_id,ordinal):
    row=input_material(db, item_id)
    if not row:return None
    context=json.loads(row['source_context'] or '{}');parts=json.loads(row['parts'])
    entry=next((e for e in [*context.get('prepared_audio',[]),*context.get('historical_audio',[])] if e['ordinal']==ordinal),None)
    if not entry:return None
    target=json.loads(row['target']) if row['target'] else json.loads(row['session_data'])['target']
    reference=entry.get('reference',{})
    if target['platform']!='qq' or not (context.get('source_message_id') or reference):return None
    from azimuthd.surfaces.qq.gateway.protocol.history_protocol import history_provider
    namespace=context.get('message_namespace')
    if namespace is None:namespace=LEGACY_NAMESPACE if history_provider({'metadata':context.get('metadata',{})})==ID_CURSOR else ''
    return {'namespace':reference.get('namespace',namespace),'chat_id':reference.get('chat_id',target['channel']),'message_id':str(reference.get('message_id') or context['source_message_id']),
        'media_index':entry['media_index'],'source':'codex','recognizer':entry['engine'],
        'status':'unavailable' if entry['status']=='no_speech' else entry['status'],
        'text':parts[entry['part_index']]['text'][len(PREFIX):],
        'attempt_id':item_id,'producer_task_id':item_id}


def install_view(db,original_tables):
    from azimuthd.core.custody.inbox.archive_custody import install_archive_projections
    install_archive_projections(db)
    native='''SELECT 'cortex' AS source,json_object(
        'producer_task_id',coalesce((SELECT min(m.source_id) FROM core_archive_imports m
            WHERE m.source=qq_origin() AND m.kind IN ('input','live-input') AND m.dest_id=i.item_id),i.item_id),
        'media_index',json_extract(a.value,'$.media_index'),
        'recognizer',json_extract(a.value,'$.engine'),'status',json_extract(a.value,'$.status'),
        'text',substr(json_extract(i.parts,'$['||json_extract(a.value,'$.part_index')||'].text'),?)) AS payload,
        i.created AS updated_at
        FROM core_archive_inbox i JOIN core_archive_sessions s USING(session_id)
        JOIN json_each(json_extract(i.source_context,'$.prepared_audio')) a
        WHERE json_extract(i.source_context,'$.prepared_audio') IS NOT NULL AND
          (json_extract(i.source_context,'$.origin_source')=qq_origin()
           OR json_extract(s.data,'$.config.archive_source')=qq_origin()
           OR json_extract(s.data,'$.config.legacy_source')=qq_origin())'''.replace('?',str(len(PREFIX)+1))
    query=native+' UNION ALL SELECT \'input\',payload,updated_at FROM ('+native+')'
    if 'voice_audit_materials' in original_tables:
        query+=' UNION ALL SELECT source,payload,updated_at FROM original.voice_audit_materials'
    db.execute('CREATE TEMP VIEW voice_audit_materials AS '+query)


class Writeback:
    def __init__(self,host):self.host=host

    async def post(self,gateway,payload):
        body=await gateway._request('POST','/api/messages/voice-material',json=payload,timeout=10)
        if body.get('status')!='ok':raise RuntimeError('voice_writeback_not_acknowledged')

    async def once(self):
        core=self.host.core;count=0
        for key, raw in source_projections(core, QUEUE, 'voice-pending', ordered=True):
            pointer=json.loads(raw);payload=material(core,pointer['item_id'],pointer['ordinal'])
            if payload is None:continue
            runtime=self.host.runtimes.get(str(payload['chat_id']))
            if runtime is None:
                producer=input_material(core, pointer['item_id'])
                if producer:runtime=self.host.runtimes.get(json.loads(producer['session_data'])['target']['channel'])
            if runtime is None:continue
            await self.post(runtime.gateway,payload)
            clear_confirmed_projection(core, QUEUE, 'voice-pending', key, raw)
            count+=1
        for origin,domain in self.host.domains.items():
            path=Path(origin)
            if not path.is_file():continue
            with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as old:
                old.row_factory=sqlite3.Row
                if not old.execute("SELECT 1 FROM sqlite_master WHERE name='voice_audit_materials'").fetchone():continue
                # Read original pending rows incrementally. A small ACK/version
                # reference suppresses repeats without mutating the old source.
                for row in old.execute("SELECT * FROM voice_audit_materials WHERE shared_state!='synced' ORDER BY updated_at"):
                    key=json.dumps([row['identity'],row['media_index'],row['source'],row['attempt_id']],separators=(',',':'))
                    version=str(row['updated_at'])
                    ack=source_projection(core, origin, 'voice-writeback-ack', key)
                    if ack==version:continue
                    payload=json.loads(row['payload']);runtime=self.host.runtimes.get(str(payload.get('chat_id')))
                    if runtime is None:continue
                    await self.post(runtime.gateway,payload)
                    refresh_source_projection(core, origin, 'voice-writeback-ack', key, version)
                    count+=1
        return count

    async def run(self):
        delay=5
        while not self.host.stopping:
            try:
                count=await self.once();delay=5
                if count:self.host.core.resolved('qq-voice-writeback',{'functional_check':'shared_voice_material_ack','result':'passed','confirmed':count})
            except asyncio.CancelledError:raise
            except Exception as exc:
                self.host.core.incident('qq-voice-writeback',{'code':type(exc).__name__,'detail':str(exc)})
                delay=min(300,delay*2)
            try:await asyncio.wait_for(self.host._stop_event.wait(),delay)
            except TimeoutError:pass
