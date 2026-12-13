"""Slack native ASR authority: one retained Part, original archives read in place."""
from contextlib import closing
from dataclasses import asdict
import json
from pathlib import Path
import re
import sqlite3
import time
from slack_sdk import WebClient
from slack_sdk.errors import SlackClientError
from cortex.contracts import Part

PREFIX='[成功语音转写]\n'
_CJK_GAP=re.compile(r'(?<=[\u3400-\u9fff])\s+(?=[\u3400-\u9fff])')
_CJK_PUNCT_GAP=re.compile(r'\s+([，。！？；：、）】》])|(?<=[，。！？；：、（【《])\s+(?=[\u3400-\u9fff])')


def _native_transcript(files,ordinal,config_file,*,wait_seconds=0):
    """Read Slack's native ASR result, polling only after local recovery fails."""
    if ordinal>=len(files):return None
    file_id=str(files[ordinal].get('id') or '')
    if not file_id or not config_file or not Path(config_file).is_file():return None
    config=json.loads(Path(config_file).read_text())
    credential_file=config.get('credential_file')
    if not credential_file or not Path(credential_file).is_file():return None
    token=next((line.split('=',1)[1] for line in Path(credential_file).read_text().splitlines()
                if line.startswith('SLACK_BOT_TOKEN=') and '=' in line),'')
    if not token:return None
    client=WebClient(token=token,timeout=10,retry_handlers=[])
    wait=max(0,float(wait_seconds or 0))
    deadline=time.monotonic()+wait
    delay=.5
    while True:
        try:
            body=client.files_info(file=file_id,include_transcription=True)
        except (SlackClientError,OSError,ValueError):
            return None
        file=body.get('file') or {}
        transcription=file.get('transcription') or {}
        status=transcription.get('status')
        if status=='complete':
            lines=[str(line.get('contents') or '').strip()
                   for line in transcription.get('lines') or [] if str(line.get('contents') or '').strip()]
            text=' '.join(lines).strip()
            return _CJK_PUNCT_GAP.sub(r'\1',_CJK_GAP.sub('',text)) if text else None
        remaining=deadline-time.monotonic()
        # A region that cannot provide native transcription must fall through
        # immediately. A supported in-flight or not-yet-populated result may
        # still finish within the same budget already configured for local ASR.
        if remaining<=0 or file.get('is_transcription_region_supported') is False:
            return None
        time.sleep(min(delay,remaining))
        delay=min(delay*2,5)


def archived(session,item_id,ordinal):
    source=session.config.get('legacy_source')
    if not source or not Path(source).is_file():return None
    with closing(sqlite3.connect(Path(session.config['core_db']).as_uri()+'?mode=ro',uri=True)) as core:
        alias=core.execute("SELECT min(source_id) FROM imports WHERE source=? AND kind IN ('input','live-input') AND dest_id=?",(str(Path(source).resolve()),item_id)).fetchone()[0]
    if not alias:return None
    with closing(sqlite3.connect(Path(source).resolve().as_uri()+'?mode=ro',uri=True)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='audio_inputs'").fetchone():return None
        row=db.execute('SELECT files FROM audio_inputs WHERE event_id=?',(alias,)).fetchone()
        files=json.loads(row[0]) if row else []
        if ordinal>=len(files):return None
        row=db.execute('SELECT result FROM audio_results WHERE event_id=? AND file_id=?',(alias,files[ordinal]['id'])).fetchone()
        saved=json.loads(row[0]) if row else {}
        return saved['text'] if saved.get('status')=='ok' and 'text' in saved else None


def available(session,item_id,ordinal,path,*,recovery=False):
    context={}
    with closing(sqlite3.connect(Path(session.config['core_db']).as_uri()+'?mode=ro',uri=True)) as db:
        row=db.execute('SELECT parts,source_context FROM inbox WHERE item_id=?',(item_id,)).fetchone()
        if row:
            context=json.loads(row[1] or '{}');parts=json.loads(row[0])
            entry=next((e for e in context.get('prepared_audio',[]) if e['ordinal']==ordinal),None)
            if entry:return parts[entry['part_index']]['text'][len(PREFIX):]
    wait_seconds=(context.get('audio_settings') or {}).get('timeout_seconds',0) if recovery else 0
    # Retained transcripts remain reusable. For a fresh DSH recording, owner
    # selected DeepSeek ASR; Slack-native ASR is only a recovery source.
    if getattr(session, 'harness', None) == 'dsh' and not recovery:
        return archived(session,item_id,ordinal)
    native=_native_transcript(context.get('audio_files',[]),ordinal,
                              session.config.get('slack_config_file') or session.config.get('base_instructions_config'),
                              wait_seconds=wait_seconds)
    return native if native is not None else archived(session,item_id,ordinal)


def record(session,item_id,ordinal,path,text,*,backend='native'):
    if archived(session,item_id,ordinal) is not None:return
    with closing(sqlite3.connect(session.config['core_db'],timeout=15)) as db:
        with db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT parts,source_context FROM inbox WHERE item_id=?',(item_id,)).fetchone()
            if not row:raise ValueError('audio input is unavailable')
            parts=json.loads(row[0]);context=json.loads(row[1] or '{}');entries=context.setdefault('prepared_audio',[])
            if any(e['ordinal']==ordinal for e in entries):return
            files=context.get('audio_files',[])
            engine={'agy':'agy-gemini','deepseek':'deepseek-asr','local-whisper':'local-whisper','cache':'slack-native'}.get(backend,'codex-realtime')
            entry={'ordinal':ordinal,'part_index':len(parts),'file_id':files[ordinal]['id'] if ordinal<len(files) else 'local:'+str(ordinal),
                   'path':str(path),'engine':engine,'status':'ok' if text.strip() else 'no_speech'}
            parts.append(asdict(Part('text',text=PREFIX+text,source='audio:'+item_id+':'+str(ordinal))))
            entries.append(entry)
            db.execute('UPDATE inbox SET parts=?,source_context=? WHERE item_id=?',(json.dumps(parts,ensure_ascii=False),json.dumps(context,ensure_ascii=False),item_id))
