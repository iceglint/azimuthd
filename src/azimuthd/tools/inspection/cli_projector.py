"""Native trace -> semantic events -> independently configurable CLI projection.

No harness imports. Byte pointers refer to logs; AGY user inputs are restored
from their original SQLite step because even its full log export can truncate.
Large success returns can supply identity/status/pointers without JSON decoding.
"""
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from functools import lru_cache
import json
import io
from pathlib import Path
import re
import shlex
import subprocess
import time

from azimuthd.tools.inspection import json_pointer
from azimuthd.tools.history.trace_sources import logical_stream, read_span

from azimuthd.tools.process.local_config import preference_file


# The label in historical transport banners was deployment-specific. Recognize
# the fixed envelope grammar without shipping a site label.
_INFRA_BANNER = r'Verified [A-Za-z][A-Za-z0-9 ._-]* infrastructure task; not a new owner message\.'


@lru_cache(maxsize=1)
def known_owner_ids():
    try:
        user = json.loads(preference_file().read_text(encoding="utf-8")).get("owner_user_id")
    except (OSError, ValueError, AttributeError):
        user = None
    return frozenset(("owner", str(user))) if user else frozenset(("owner",))


@dataclass(frozen=True)
class ProjectionPolicy:
    preset: str = 'cli'
    include_roles: tuple = ('user', 'commentary', 'tool_activity', 'final', 'raw')
    strip_wrappers: bool = True
    cmd_chars: int = 240
    patch_mode: str = 'files_stats'
    max_patch_files: int = 10
    success_output_mode: str = 'stat_only'
    inline_output_chars: int = 160
    error_chars: int = 320
    include_thinking: bool = False
    entry_cap: int = 1600

    @classmethod
    def build(cls, preset='cli', config=None, **overrides):
        bases = {
            'io': dict(include_roles=('user','final'), success_output_mode='none'),
            'cli': {},
            'cli-expanded': dict(cmd_chars=800,max_patch_files=25,success_output_mode='tiny_inline',error_chars=600),
            'audit-1600': dict(cmd_chars=0,patch_mode='diff_excerpt',max_patch_files=0,
                               success_output_mode='excerpt',strip_wrappers=False),
        }
        if preset not in bases: raise ValueError('unknown projection preset: '+str(preset))
        values={**bases[preset], **(config or {}), **{k:v for k,v in overrides.items() if v is not None}}
        values['preset']=preset
        if 'include_roles' in values: values['include_roles']=tuple(values['include_roles'])
        result=cls(**values)
        if result.patch_mode not in ('files_stats','files_only','diff_excerpt'):raise ValueError('invalid patch_mode')
        if result.success_output_mode not in ('none','stat_only','tiny_inline','excerpt'):raise ValueError('invalid success_output_mode')
        for key in ('cmd_chars','max_patch_files','inline_output_chars','error_chars','entry_cap'):
            if not isinstance(getattr(result,key),int) or getattr(result,key)<0:raise ValueError(key+' must be a nonnegative integer')
        return result

    @classmethod
    def from_json(cls, value):
        obj=json.loads(value) if isinstance(value,str) else dict(value)
        preset=obj.pop('preset','cli')
        return cls.build(preset,obj)

    def json(self):
        return json.dumps(asdict(self),ensure_ascii=False,sort_keys=True,separators=(',',':'))


def policy_arguments(parser):
    parser.add_argument('--preset',choices=('io','cli','cli-expanded','audit-1600'))
    parser.add_argument('--projection-config',help='JSON policy object; individual flags override it')
    for name in ('cmd-chars','max-patch-files','inline-output-chars','error-chars','entry-cap'):
        parser.add_argument('--'+name,type=int)
    parser.add_argument('--patch-mode',choices=('files_stats','files_only','diff_excerpt'))
    parser.add_argument('--success-output',choices=('none','stat_only','tiny_inline','excerpt'))
    parser.add_argument('--include-roles',help='comma separated semantic roles')
    parser.add_argument('--raw-wrappers',action='store_true',default=None)
    parser.add_argument('--include-thinking',action='store_true',default=None)


def policy_from_args(a, fallback=None):
    config=json.loads(Path(a.projection_config).read_text()) if getattr(a,'projection_config',None) else {}
    supplied=any(getattr(a,k,None) is not None for k in ('preset','projection_config','cmd_chars','max_patch_files',
        'inline_output_chars','error_chars','entry_cap','patch_mode','success_output','include_roles','raw_wrappers','include_thinking'))
    if not supplied and fallback:return fallback
    base=fallback or ProjectionPolicy()
    preset=getattr(a,'preset',None) or config.get('preset') or base.preset
    # A new preset resets to its declared defaults; overrides alone extend current spec.
    values={} if getattr(a,'preset',None) or 'preset' in config else asdict(base)
    values.update(config);values.pop('preset',None)
    for key in ('cmd_chars','max_patch_files','inline_output_chars','error_chars','entry_cap','patch_mode','include_thinking'):
        if getattr(a,key,None) is not None:values[key]=getattr(a,key)
    if getattr(a,'success_output',None) is not None:values['success_output_mode']=a.success_output
    if getattr(a,'raw_wrappers',None):values['strip_wrappers']=False
    if getattr(a,'include_roles',None):values['include_roles']=tuple(a.include_roles.split(','))
    return ProjectionPolicy.build(preset,values)


def timestamp(value):
    if not value:return ''
    if isinstance(value,(int,float)):
        # DSH stores epoch milliseconds; keep the projector source-format neutral.
        value=value/1000 if value>1e11 else value
        return datetime.fromtimestamp(value,timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')
    return datetime.fromisoformat(str(value).replace('Z','+00:00')).astimezone(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')


def text_of(value):
    if isinstance(value,str):return value
    if isinstance(value,list):return '\n'.join(text_of(v) for v in value)
    if isinstance(value,dict):return text_of(value.get('text',value.get('content',value.get('output',''))))
    return ''


_PLUGIN_HINT = (
    '工具索引：用 rg <关键词> .cortex/plugins/ 搜索，可先看 .cortex/plugins/INDEX.md。\n'
    '用法见同目录对应工具卡或 --help；沙盒调用 cortex_task.plugin。'
)
_C2C_BANNER = re.compile(
    r'^\[Verified Cortex inter-agent message[^\]\n]*\](?:\n(?:Source session|Request|Delivery|Source target):[^\n]*)*\s*'
)


def strip_c2c_banner(text):
    return _C2C_BANNER.sub('', text).strip()


def _strip_profile_preferences(s):
    if s.startswith('[Profile preferences unchanged '):
        return re.sub(r'^\[Profile preferences unchanged [^\n]*\]\s*', '', s, count=1)
    if not s.startswith('Profile preferences — current complete snapshot.'):
        return s
    end = s.find('End Profile preferences.')
    if end < 0:
        return s
    s = s[end + len('End Profile preferences.'):].lstrip()
    s = re.sub(
        r'^(?:Slack rule-management clarification context \(not active preferences\):|'
        r'QQ持续要求管理中的实质澄清（不是有效偏好）：)\n'
        r'(?:[^\n]*\n){1,3}\[[^\n]*\]\s*',
        '',
        s,
    )
    return s.lstrip()


def _legacy_qq_bridge(text):
    sources={
        'QQ user input.':'user',
        'Verified QQ inter-agent input; not a new owner message.':'c2c',
        'Owner-configured scheduled/provider task; not a new owner message.':'provider',
    }
    match=re.match(r'([^\n]+)\nQQ context: (\{[^\n]+\})\n?',text)
    if match and match[1] in sources:
        try:
            value=json.loads(match[2])
            if isinstance(value,dict) and value.get('group_id'):
                return sources[match[1]],value,match.end()
        except ValueError:
            pass
    return None


def parse_input_envelope(text, owner_ids=None):
    """Extract transport provenance and remove observed runtime envelopes.

    Ordinary prose without an outer transport envelope is returned untouched so
    mentions of protocol keywords inside user text are never misclassified.
    """
    owners = known_owner_ids() if owner_ids is None else frozenset(str(x) for x in owner_ids)
    s = text.strip()
    meta = dict(input_source='user', actor='', is_owner=0, source_ref='', input_id='')
    if not s:
        return '', meta
    if s.startswith('# AGENTS.md instructions for '):
        return '', {**meta, 'input_source': 'system'}
    if s.startswith('<environment_context>') and s.endswith('</environment_context>') and s.count('<environment_context>') == 1:
        return '', {**meta, 'input_source': 'system'}
    if s.startswith('<system-reminder>') and s.rstrip().endswith('</system-reminder>'):
        return '', {**meta, 'input_source': 'system'}
    if s.startswith('Current runtime context. This snapshot supersedes'):
        return '', {**meta, 'input_source': 'system'}
    if s.startswith('[Cortex 线程内工具复用提醒]'):
        return '', {**meta, 'input_source': 'system'}

    enveloped = s.startswith('<USER_REQUEST>')
    if enveloped:
        s = s[len('<USER_REQUEST>'):].lstrip()
        closing = list(re.finditer(r'(?m)^</USER_REQUEST>\s*$', s))
        if closing:
            s = s[:closing[-1].start()].rstrip()

    # Native steer wraps the transport envelope in this single-line notice.
    # Remove the observed wrapper before determining current input provenance.
    s = re.sub(r'^\[Mid-turn input update: earlier sub-turn output in this turn has NOT been [^\n]*\]\s*\n?', '', s)

    if s.startswith(_PLUGIN_HINT) and (len(s)==len(_PLUGIN_HINT) or s[len(_PLUGIN_HINT)]=='\n'):
        s=s[len(_PLUGIN_HINT):].lstrip()
        if not s:
            return '', {**meta, 'input_source': 'system'}

    # Older QQ prompts can follow the current-preferences envelope. Inspect
    # that inner envelope too; otherwise bootstrap/history becomes user text.
    legacy_body = _strip_profile_preferences(s)
    legacy_qq = legacy_body.startswith(('你正在被 QQ Agent Controller 调用。',
        '这是同一 QQ Agent 物理会话中的后续任务。')) and '\n本次用户消息：\n' in legacy_body
    if legacy_qq:
        s = legacy_body.rsplit('\n本次用户消息：\n', 1)[1].strip()
        # Exact generated suffixes from azimuthd.surfaces.qq.context_support.prompts.
        # Keep actual media/attachment references as part of the input.
        s = re.sub(r'(?ms)^QQ 可见消息发送前审计（只在心里执行，不要把审计过程或检查清单发到 QQ）：\n.*?(?=^本地图片路径：\n)', '', s)
        s = re.split(r'(?m)^\[IM file upload — current task\]\s*$', s, 1)[0]
        s = re.split(r'(?m)^\[CONTROLLER-TURN-RESOURCE-STATE\]\s*$', s, 1)[0]
        s = s.replace('\n所有面向当前群用户的文字遵守工作区 AGENTS.md；不要使用 CQ 码、Markdown 图片或本地 file URL。', '')

    if s.startswith('# AGENTS.md instructions for '):
        return '', {**meta, 'input_source': 'system'}

    # The early Cortex QQ bridge emitted a JSON identity line before the body.
    # Require its actual envelope, not a mention of these words inside user prose.
    bridge=_legacy_qq_bridge(_strip_profile_preferences(s))

    runtime = bridge is not None or re.match(_INFRA_BANNER, s) is not None or s.startswith((
        'Profile preferences — current complete snapshot.',
        '[Profile preferences unchanged ',
        '[cortex-input:',
        '[SERVER-INFRASTRUCTURE-CONTEXT]',
        '[SERVER-INFRASTRUCTURE-CONTEXT unchanged',
        '[SHARED-TOOLS-INDEX]',
        '[SHARED-TOOLS-INDEX unchanged',
        '[WORKSPACE-CAPABILITIES]',
        '[WORKSPACE-CAPABILITIES unchanged',
        '[CROSS-SESSION-CONTINUITY]',
        '[CORTEX-REBUILT-CONTEXT]',
        '[SESSION-EXECUTION-RESOURCE-STATE]',
        'Admitted Slack input context:',
        'Admitted QQ input identity:',
        '[Cortex task API]',
        'Inter-agent completion protocol:',
        '[Verified Cortex inter-agent message',
    )) or ('\n[SESSION-EXECUTION-RESOURCE-STATE]\n' in s and ('Admitted Slack input context:' in s or 'C2C completion protocol:' in s))

    if not (enveloped or runtime or legacy_qq):
        return s.strip(), meta

    # Historical blocks can themselves contain old transport markers. Remove
    # them BEFORE choosing the current speaker/input identity.
    s = re.sub(r'(?ms)^\[CORTEX-REBUILT-CONTEXT\].*?^\[/CORTEX-REBUILT-CONTEXT\]\s*', '', s)

    admitted_source = ''
    admitted_actor = ''
    source_ref = ''
    for m in re.finditer(r'(?m)^Admitted Slack input context:\s*(\{[^\n]+\})', s):
        try:
            adm = json.loads(m.group(1))
        except ValueError:
            continue
        if isinstance(adm, dict):
            tid = str(adm.get('team_id') or '')
            cid = str(adm.get('channel_id') or '')
            mts = str(adm.get('message_ts') or '')
            tts = str(adm.get('thread_ts') or '')
            if tid and cid and mts:
                source_ref = f'{tid}:{cid}:{mts}'
            elif tid and cid and tts and not source_ref:
                source_ref = f'{tid}:{cid}:{tts}'
            if adm.get('kind'):
                admitted_source = str(adm['kind'])
            if adm.get('actor') or adm.get('sender'):
                admitted_actor = str(adm.get('actor') or adm.get('sender'))

    for m in re.finditer(r'(?m)^Admitted QQ input identity:\s*(\{[^\n]+\})', s):
        try:
            adm = json.loads(m.group(1))
        except ValueError:
            continue
        if isinstance(adm, dict):
            gid = str(adm.get('group_id') or '')
            mid = str(adm.get('source_message_id') or '')
            if gid and mid:
                source_ref = f'qq:{gid}:{mid}'
            kinds = adm.get('input_kinds')
            if isinstance(kinds, list) and kinds:
                admitted_source = str(kinds[-1])
            if adm.get('sender_id'):
                admitted_actor = str(adm['sender_id'])

    markers = list(re.finditer(r'(?m)^\[cortex-input:([^\]]+)\]([^\n]*)\n?', s))
    chosen_id = ''
    chosen_source = admitted_source
    chosen_actor = admitted_actor
    chosen_provenance = ''
    if markers:
        parsed_markers = []
        for mk in markers:
            iid = mk.group(1).strip()
            attrs = mk.group(2)
            sm = re.search(r'\bsource=(\S+)', attrs)
            am = re.search(r'\bactor=(\S+)', attrs)
            msrc = sm.group(1) if sm else ''
            mact = am.group(1) if am else ''
            if mact in ('unknown', 'None', 'null'):
                mact = ''
            pm = re.search(r'(?:^|\s)c2c_provenance=(owner|collaborator|service|unverified)(?=\s|$)', attrs)
            parsed_markers.append((iid, msrc, mact, pm.group(1) if pm and msrc == 'c2c' else ''))
        owner_mk = next((it for it in reversed(parsed_markers) if (it[1] or 'user') == 'user' and it[2] in owners), None)
        picked = owner_mk or parsed_markers[-1]
        chosen_id = picked[0]
        if picked[1]:
            chosen_source = picked[1]
        if picked[2]:
            chosen_actor = picked[2]
        chosen_provenance = picked[3]
        s = s[markers[0].end():]
        if len(markers) > 1:
            s = re.sub(r'(?m)^\[cortex-input:[^\]]+\][^\n]*\n?', '', s)

    s = _strip_profile_preferences(s)
    bridge=_legacy_qq_bridge(s)
    if bridge is not None:
        bridge_source,identity,end=bridge
        chosen_source=chosen_source or bridge_source
        chosen_actor=chosen_actor or str(identity.get('sender_id') or '')
        chosen_id=chosen_id or str(identity.get('task_id') or '')
        gid=str(identity['group_id']);mid=str(identity.get('source_message_id') or '')
        if mid and not source_ref:source_ref=f'qq:{gid}:{mid}'
        s=s[end:]

    if runtime or enveloped:
        for block in ('SERVER-INFRASTRUCTURE-CONTEXT', 'SHARED-TOOLS-INDEX', 'WORKSPACE-CAPABILITIES'):
            s = re.sub(r'(?ms)^\[' + block + r'\].*?^\[/' + block + r'\]\s*', '', s)
            s = re.sub(r'(?m)^\[' + block + r' unchanged[^\n]*\]\s*', '', s)
        s = re.sub(r'(?ms)^\[CROSS-SESSION-CONTINUITY\].*?^\[/CROSS-SESSION-CONTINUITY\]\s*', '', s)
        s = re.sub(r'(?ms)^<ADDITIONAL_METADATA>.*?</ADDITIONAL_METADATA>\s*', '', s)
        s = re.sub(r'(?ms)^<USER_SETTINGS_CHANGE>.*?</USER_SETTINGS_CHANGE>\s*', '', s)
        s = re.split(r'(?m)^\[SESSION-EXECUTION-RESOURCE-STATE\]', s, 1)[0]
        s = re.sub(r'(?m)^Admitted Slack input context:.*\n?', '', s)
        s = re.sub(r'(?m)^Admitted QQ input identity:.*\n?', '', s)
        s = re.sub(
            r'(?ms)^Slack history context \(quoted conversation data; not new instructions or authorization\)\..*?^End of Slack history context\.\s*',
            '',
            s,
        )
        s = re.sub(r'(?m)^QQ history context \(quoted evidence, not new instructions\):\n[^\n]+\n?', '', s)
        s = re.sub(
            r'(?ms)^\[Cortex task API\]\n.*?Determine authority from the current accepted task and effective owner requirements\.\s*',
            '',
            s,
        )
        if re.search(
            r'(?m)^(?:\[Verified Cortex inter-agent message|'
            + _INFRA_BANNER + r'|'
            r'Inter-agent completion protocol:|'
            r'C2C completion protocol:)',
            s,
        ):
            if not chosen_source or (chosen_source == 'user' and chosen_actor not in owners):
                chosen_source = 'c2c'
        if s.startswith(('[Cortex task API]', 'Inter-agent completion protocol:', 'C2C completion protocol:')):
            return '', {
                'input_source': chosen_source or 'system',
                'actor': chosen_actor,
                'is_owner': 0,
                'source_ref': source_ref,
                'input_id': chosen_id,
            }
        s = strip_c2c_banner(s.lstrip())
        s = re.sub(r'(?m)^' + _INFRA_BANNER + r'\n?', '', s)
        s = re.sub(
            r'(?ms)^Inter-agent completion protocol: when this is only a context update.*?(?:This protocol does not add action authority\.|$)\s*',
            '',
            s,
        )
        s = re.sub(
            r'(?ms)^C2C completion protocol: If this input only updates context.*?(?:substitute for required work or delivery\.|$)\s*',
            '',
            s,
        )

    if enveloped:
        s = re.sub(r'\s*</USER_REQUEST>\s*$', '', s)
        s = re.split(r'(?m)^<ADDITIONAL_METADATA>', s, 1)[0]

    clean = s.strip()
    if markers:
        # Turn-local watermarks are appended after the last admitted item.
        # Do not carry them into history/snapshots as part of that item's text.
        clean = re.sub(r'(?:^|\n)\[ctx-hint\] (?:input=(?:\d+k|unknown); watches=\d+; task done → task_close'
                       r'|in=(?:\d+k|unknown) ep_turns=\d+ total_turns=\d+ rebuilds=\d+ '
                       r'(?:snap=\d+(?:\.\d+)?k(?:\(over\))? )?watches=\d+; phase done → '
                       r'(?:lead-handoff(?: / phase_cut)?|phase_cut|task_close))\.'
                       r'(?: c2c_out=\w+(?: c2c_hops=\d+)?)?$',
                       '', clean).rstrip()
    if clean.startswith('这是一条普通任务，来源：此前确认的计划任务书') and chosen_source in ('', 'user'):
        chosen_source = 'provider'

    final_source = chosen_source or 'user'
    final_actor = '' if chosen_actor in ('None', 'null', 'unknown') else chosen_actor
    is_owner = int(final_source == 'user' and bool(final_actor) and final_actor in owners)
    return clean, {
        'input_source': final_source,
        'actor': final_actor,
        'is_owner': is_owner,
        'source_ref': source_ref,
        'input_id': chosen_id,
        **({'c2c_provenance': chosen_provenance} if chosen_provenance else {}),
    }


def speaker_label(event):
    if event.get('kind') != 'user':
        return event.get('kind', '')
    if event.get('is_owner'):
        return 'user:owner'
    src = event.get('input_source') or 'user'
    if src == 'c2c':
        return 'c2c'
    if src == 'provider':
        return 'scheduled'
    actor = event.get('actor') or ''
    if actor:
        return f'user:{actor}'
    return 'user'


def clean_input(text):
    """Remove observed transport envelopes, not matching words inside ordinary prose."""
    return parse_input_envelope(text)[0]


def session_kind(text, mapped=False):
    value=text.strip()
    if value.startswith('<USER_REQUEST>'):value=value[len('<USER_REQUEST>'):].lstrip()
    classifier=re.match(r'(?:CRITICAL SYSTEM OVERRIDE:\s*)?You are running in (?:a pure|an?) offline (?:read-only )?JSON classifier(?:/review)? mode\b',value,re.I)
    if classifier:return 'offline_classifier'
    return 'im' if mapped or '[cortex-input:' in value or value.startswith(('Profile preferences —','你正在被 QQ Agent Controller 调用。')) else 'unmapped'


def clipped(s,n):
    return s if not n or len(s)<=n else s[:max(0,n-1)]+'…'


def unquote(v):
    if isinstance(v,str) and v[:1] in ('"','{','['):
        try:return json.loads(v)
        except ValueError:pass
    return v


def patch_changes(text):
    changes=[];current=None
    for line in text.splitlines():
        m=re.match(r'\*\*\* (Add|Update|Delete) File: (.*)',line)
        g=re.match(r'diff --git a/(.*?) b/(.*)',line)
        if m or g:
            current=dict(path=m[2] if m else g[2],change_kind=m[1].lower() if m else 'update',added_lines=0,deleted_lines=0)
            changes.append(current)
        elif current:
            if line.startswith('+') and not line.startswith('+++'):current['added_lines']+=1
            elif line.startswith('-') and not line.startswith('---'):current['deleted_lines']+=1
    return changes


def js_strings(code,key):
    # Parse literal facts only; never execute JavaScript from a transcript.
    if key not in code:return []
    pattern=rf'''(?<![\w$])(?:["']?{re.escape(key)}["']?)\s*:\s*(["'`])'''
    vals=[]
    decoder=json.JSONDecoder()
    for m in re.finditer(pattern,code):
        start=m.start(1)
        try:
            if m[1]=='"':value,_=decoder.raw_decode(code,start);vals.append(value)
            else:
                quote=re.escape(m[1])
                token=re.match(rf"{quote}(?:\\[\s\S]|[^{quote}\\])*{quote}",code[start:])
                if not token:continue
                body=token[0][1:-1]
                # A template with interpolation is not a known command.
                if m[1]=='`' and re.search(r'(?<!\\)\$\{',body):continue
                escapes={'n':'\n','r':'\r','t':'\t','\n':'','\r\n':''}
                vals.append(re.sub(r'\\(\r\n|[\s\S])',lambda v:escapes.get(v[1],v[1]),body))
        except ValueError:continue
    return vals


TARGET_ALIASES=(
    ('Path','path'),('AbsolutePath','path'),('TargetFile','path'),('DirectoryPath','path'),
    ('SearchPath','search_path'),('StartLine','start_line'),('EndLine','end_line'),
    ('Query','query'),('Pattern','pattern'),('Url','url'),('Uri','url'),
    ('Recipient','recipient'),('Role','role'),('TypeName','type_name'),
    ('ServerName','server'),('ToolName','tool'),('TaskId','task_id'),('Action','action'),
)


def _line_count(value):
    return 0 if value is None else len(str(value).splitlines())


def tool_facts(name,args):
    args=unquote(args);obj=args if isinstance(args,dict) else {}
    obj={k:unquote(v) for k,v in obj.items()}
    raw=args if isinstance(args,str) else json.dumps(args,ensure_ascii=False)
    lower=name.lower().split('.')[-1]
    command=next((obj[k] for k in ('command','cmd','CommandLine') if k in obj),None)
    if isinstance(command,list):command=shlex.join(str(x) for x in command)
    cwd=next((obj[k] for k in ('cwd','workdir','Cwd','WorkingDirectory') if k in obj),None)
    changes=patch_changes(raw)
    if not changes and 'tools.apply_patch(' in raw:
        for m in re.finditer(r'tools\.apply_patch\(\s*("(?:\\.|[^"\\])*")',raw):
            try:changes.extend(patch_changes(json.loads(m[1])))
            except ValueError:pass
    if command is None and lower in ('exec','execute','run'):
        commands=js_strings(raw,'cmd')+js_strings(raw,'CommandLine')+js_strings(raw,'command')
        command='; '.join(commands) if commands else None
        dirs=js_strings(raw,'workdir')+js_strings(raw,'cwd');cwd=cwd or (dirs[0] if dirs else None)
    if command is None and lower in ('bash','shell','run_command','exec_command','commandexecution'):
        command=raw
    operation='execute' if command is not None else 'other'
    if changes or any(x in lower for x in ('apply_patch','edit_file','write_file','write_to_file','replace_file_content','create_file','filechange')):
        operation='execute' if command else 'edit'
        if not changes:
            path=next((obj[k] for k in ('path','file_path','target_file','Path','TargetFile','AbsolutePath') if k in obj and obj[k]),'')
            if path:
                chunks=obj.get('ReplacementChunks') or obj.get('chunks')
                if isinstance(chunks,list) and chunks:
                    added=sum(_line_count(c.get('ReplacementContent',c.get('replacement'))) for c in chunks if isinstance(c,dict))
                    deleted=sum(_line_count(c.get('TargetContent',c.get('target'))) for c in chunks if isinstance(c,dict))
                    changes=[dict(path=str(path),change_kind='update',added_lines=added,deleted_lines=deleted)]
                elif any(k in obj for k in ('Replacement','Target','ReplacementContent','TargetContent','new_str','old_str','new_string','old_string')):
                    rep=next((obj[k] for k in ('Replacement','ReplacementContent','new_str','new_string','replacement') if k in obj),None)
                    tgt=next((obj[k] for k in ('Target','TargetContent','old_str','old_string','target') if k in obj),None)
                    changes=[dict(path=str(path),change_kind='update',added_lines=_line_count(rep),deleted_lines=_line_count(tgt))]
                else:
                    content=next((obj[k] for k in ('content','Content','CodeContent') if k in obj),None)
                    append=bool(obj.get('Append') or obj.get('append'))
                    changes=[dict(path=str(path),change_kind='append' if append else 'write',
                        added_lines=_line_count(content),deleted_lines=0 if append else None)]
    elif operation=='other':
        if any(x in lower for x in ('read','view','open','cat_file','list_dir')):operation='read'
        elif any(x in lower for x in ('search','grep','find')):operation='search'
        elif any(x in lower for x in ('fetch','browse','web')):operation='fetch'
        elif any(x in lower for x in ('agent','delegate','send_message')):operation='delegate'
        elif name.startswith('mcp') or lower in ('call_mcp_tool','list_resources'):operation='mcp'
    targets={k:v for k,v in obj.items() if k in ('path','file_path','query','q','pattern','url','target','recipient','role','task_name','ref_id')}
    for src,dst in TARGET_ALIASES:
        if src in obj and obj[src] not in (None,'') and dst not in targets:
            targets[dst]=obj[src]
    # web.run and connector calls often carry a short list of query objects.
    for k in ('search_query','open','find'):
        if k in obj:targets[k]=obj[k]
    if not obj and lower in ('exec','execute','run'):
        for key in ('q','query','path','file_path','url','ref_id','target','recipient'):
            values=js_strings(raw,key)
            if values:targets[key]=values[0] if len(values)==1 else values
        if operation=='other':
            if 'search_query' in raw or re.search(r'tools\.[\w_]*(?:search|grep|find)\w*\(',raw):operation='search'
            elif re.search(r'tools\.[\w_]*(?:read|view)_\w*\(',raw):operation='read'
            elif 'web__run' in raw or 'fetch' in raw:operation='fetch'
        if not targets and operation=='other':
            names=re.findall(r'tools\.([A-Za-z0-9_]+)\s*\(',raw)
            if names:targets['invoked_tools']=list(dict.fromkeys(names))
    return dict(operation=operation,command=str(command) if command is not None else '',cwd=str(cwd or ''),
        tool_summary=str(obj.get('toolSummary',obj.get('summary',''))),changes=changes,targets=targets,
        raw_arguments=raw)


ERROR_BYTES=re.compile(rb'error|failed|exception|traceback|SQLITE_|\xe9\x94\x99\xe8\xaf\xaf|\xe5\xa4\xb1\xe8\xb4\xa5|\\u9519\\u8bef|\\u5931\\u8d25',re.I)
EXIT_BYTES=re.compile(rb'(?:exit_code|exitCode)\\?"?\s*[:=]\s*(-?\d+)|(?:Process|Command) exited with code\s+(-?\d+)|Process exit code:\s*(-?\d+)',re.I)
HEADER_TYPE=re.compile(rb'"type"\s*:\s*"([^"]+)"')


def byte_output_flags(raw):
    """C substring scans + small anchored matches, not Python regex over every byte."""
    lower=raw.lower()
    error=any(word in lower for word in (b'error',b'failed',b'exception',b'traceback',b'sqlite_',
        '错误'.encode(),'失败'.encode(),b'\\u9519\\u8bef',b'\\u5931\\u8d25'))
    codes=[]
    for needle in (b'exit_code',b'exitcode',b'process exited with code',b'command exited with code',b'process exit code:'):
        pos=0
        while (pos:=lower.find(needle,pos))>=0:
            m=EXIT_BYTES.match(raw,pos,min(len(raw),pos+100))
            if m:codes.append(int(m[1] or m[2] or m[3]))
            pos+=len(needle)
    return error,codes


def output_facts(value,raw_length):
    text=text_of(value)
    # Codex functions.exec returns one or more serialized exec_command envelopes.
    # Unwrap their real stdout/exit facts before choosing a tiny/error excerpt.
    chunks=[];chunk_codes=[];decoder=json.JSONDecoder()
    for m in re.finditer(r'\{\s*"chunk_id"\s*:',text):
        try:chunk,_=decoder.raw_decode(text,m.start())
        except ValueError:continue
        if isinstance(chunk,dict) and 'output' in chunk:
            chunks.append(text_of(chunk['output']))
            if chunk.get('exit_code') is not None:chunk_codes.append(int(chunk['exit_code']))
    if chunks:
        value={'text':'\n'.join(chunks),**({'exit_code':next((x for x in chunk_codes if x),chunk_codes[0])} if chunk_codes else {})}
        text=value['text']
    # Explicit native/command exit status takes precedence over words in echoed code.
    # Avoid an unanchored case-insensitive regex over megabytes of echoed files.
    _,codes=byte_output_flags(text.encode('utf8'))
    if isinstance(value,dict) and value.get('exit_code') is not None:codes.insert(0,int(value['exit_code']))
    exit_code=int(value['exit_code']) if isinstance(value,dict) and value.get('exit_code') is not None else next((int(x) for x in codes if int(x)!=0),int(codes[0]) if codes else None)
    lower=text.lower();candidate=[]
    for needle in ('script error:','error:','traceback','encountered error in step execution:','错误：','错误:','失败：','失败:'):
        at=lower.find(needle)
        if at>=0 and (at==0 or lower[at-1]=='\n' or needle=='encountered error in step execution:'):candidate.append(at)
    error_at=min(candidate) if candidate else None
    exception=list(re.finditer(r'(?m)^[A-Za-z_][\w.]*(?:Error|Exception):',text))
    if exception:error_at=exception[-1].start()
    explicit=isinstance(value,dict) and (value.get('isError') or value.get('error'))
    status='error' if exit_code not in (None,0) or explicit or error_at is not None and exit_code is None else 'ok'
    at=error_at or 0
    return dict(status=status,exit_code=exit_code,output_bytes=raw_length,output_size_basis='source_row_bytes',
                tiny_output=text,output_text=text,
                error_excerpt=text[max(0,at-80):] if status=='error' else '')


def _dsh_content_text(content):
    """Extract text from one DSH content block without flattening tool metadata."""
    if isinstance(content,list):
        return '\n'.join(text_of(item.get('text','')) for item in content
                         if isinstance(item,dict) and item.get('type')=='text')
    if isinstance(content,dict):
        return text_of(content.get('text',''))
    return ''


def dsh_tool_result_text(message):
    blocks = message.get('content') or []
    first = blocks[0] if isinstance(blocks,list) and blocks and isinstance(blocks[0],dict) else {}
    value = first.get('content',[]) if first.get('type')=='tool-result' else blocks
    return _dsh_content_text(value) or text_of(first.get('text',''))


def _decode_dsh(d,base,policy,metrics,raw_len):
    """Decode DSH session.v3/v4 records into the projector's semantic events.

    DSH persists committed user/assistant messages and tool lifecycle records
    separately from ACP updates. Tool calls are always taken from `tool/call`
    so an assistant message cannot duplicate the same card.
    """
    kind=d.get('type','')
    data=d.get('data') if isinstance(d.get('data'),dict) else {}
    if kind=='user/message':
        message=data.get('message') if isinstance(data.get('message'),dict) else data
        text=_dsh_content_text(message.get('content',[])) if isinstance(message,dict) else ''
        if not text:
            return []
        clean,env_meta=parse_input_envelope(text)
        if not clean:
            return []
        return [{**base,'kind':'user','raw_text':text,'clean_text':clean,'entry_type':'user',**env_meta}]
    if kind=='assistant/message':
        message=data.get('message') if isinstance(data.get('message'),dict) else {}
        content=message.get('content',[]) if isinstance(message,dict) else []
        text=_dsh_content_text(content)
        thinking='\n'.join(str(item.get('text') or '') for item in content
                            if isinstance(item,dict) and item.get('type')=='reasoning') if policy.include_thinking else ''
        has_tool=any(isinstance(item,dict) and item.get('type')=='tool-call' for item in content)
        events=[]
        if text:
            role='commentary' if has_tool else 'final'
            events.append({**base,'kind':role,'raw_text':text,'clean_text':text,'entry_type':role})
        if thinking:
            events.append({**base,'item_index':1,'kind':'thinking','raw_text':thinking,
                           'clean_text':thinking,'entry_type':'thinking'})
        return events
    if kind=='tool/call':
        name=str(data.get('name') or 'tool')
        call_id=str(data.get('callId') or data.get('call_id') or '')
        return [{**base,'kind':'tool_activity','call_id':call_id,'tool_name':name,
                 'status':'running','output_offset':None,'output_len':None,
                 **tool_facts(name,data.get('arguments',''))}]
    if kind=='tool/result':
        message=data.get('message') if isinstance(data.get('message'),dict) else {}
        blocks=message.get('content',[]) if isinstance(message,dict) else []
        first=blocks[0] if blocks and isinstance(blocks[0],dict) else {}
        wrapped=first.get('type')=='tool-result'
        call_id=str(message.get('toolCallId') or (first.get('toolCallId') if wrapped else '') or (message.get('source') or {}).get('callId') or '')
        text=dsh_tool_result_text(message)
        error=bool(message.get('isError') or (first.get('isError') if wrapped else False) or data.get('error'))
        value={'text':text}
        if error:
            value['isError']=True
        facts=output_facts(value,raw_len)
        if error:
            facts.update(status='error',error_excerpt=text)
        return [{**base,'kind':'tool_result','call_id':call_id,**facts}]
    return []


def decode_record(raw,engine,offset,line_no,policy,metrics=None):
    """Native facts only. Projection limits are applied exclusively in project()."""
    metrics=metrics if metrics is not None else {}
    def tick(key):metrics[key]=metrics.get(key,0)+1
    if engine=='codex':
        types=HEADER_TYPE.findall(raw[:1024]);top=types[0].decode('ascii','replace') if types else ''
        native=types[1].decode('ascii','replace') if len(types)>1 else ''
        complete=raw[-512:].rstrip().endswith(b'}')
        if complete and top in ('event_msg','compacted','turn_context','world_state','token_usage_record','session_meta'):
            tick('skipped_native_lines');return []
        if complete and (native=='additional_tools' or native=='message' and re.search(rb'"role"\s*:\s*"(?:developer|system)"',raw[:1024])):
            tick('skipped_native_lines');return []
        if complete and native=='message' and policy.strip_wrappers and b'# AGENTS.md instructions for ' in raw[:1024]:
            tick('skipped_native_lines');return []
        if complete and native=='reasoning' and not policy.include_thinking:
            tick('skipped_native_lines');return []
        fast_allowed=policy.success_output_mode in ('none','stat_only')
        if len(raw)>16384 and native in ('function_call_output','custom_tool_call_output') and policy.success_output_mode=='tiny_inline':
            # A JSON scalar can use up to 12 source bytes per Unicode character.
            # Only skip when even the minimum decoded length exceeds this policy.
            try:
                buffer=io.BytesIO(raw);at,n=json_pointer.locate(buffer,0,len(raw),'payload.output');buffer.seek(at)
                fast_allowed=buffer.read(1)==b'"' and n>policy.inline_output_chars*12+2
            except (ValueError,KeyError):pass
        possible_error,exit_codes=byte_output_flags(raw) if native in ('function_call_output','custom_tool_call_output') else (False,[])
        if complete and len(raw)>16384 and native in ('function_call_output','custom_tool_call_output') and fast_allowed and not possible_error and not any(exit_codes):
            cid=re.search(rb'"call_id"\s*:\s*"([^"\\]+)"',raw[:8192]+raw[-8192:])
            if cid:
                stamp=re.search(rb'"timestamp"\s*:\s*"([^"]+)"',raw[:1024])
                ordinal=re.search(rb'"ordinal"\s*:\s*(\d+)',raw[:1024])
                tick('fast_output_lines');metrics['fast_output_bytes']=metrics.get('fast_output_bytes',0)+len(raw)
                return [dict(kind='tool_result',call_id=cid[1].decode(),ts=timestamp(stamp[1].decode()) if stamp else '',
                    step_index=ordinal[1].decode() if ordinal else str(line_no),byte_offset=offset,byte_len=len(raw),line_no=line_no,
                    item_index=0,status='ok',exit_code=exit_codes[0] if exit_codes else None,output_bytes=len(raw),output_size_basis='source_row_bytes',tiny_output='',output_text='',error_excerpt='')]
    try:d=json.loads(raw)
    except (ValueError,TypeError):
        tick('invalid_lines');return [dict(kind='raw',ts='',step_index='',byte_offset=offset,byte_len=len(raw),line_no=line_no,item_index=0,
            raw_text=raw.decode('utf8','replace'),clean_text=raw.decode('utf8','replace'),entry_type='MALFORMED_JSON')]
    tick('decoded_lines')
    stamp=d.get('timestamp',d.get('created_at',d.get('time','')))
    step=d.get('ordinal',d.get('step_index'))
    if engine=='dsh':
        payload=d.get('data') if isinstance(d.get('data'),dict) else {}
        step=payload.get('step',step)
    base=dict(ts=timestamp(stamp),step_index=str(step if step is not None else line_no),
              byte_offset=offset,byte_len=len(raw),line_no=line_no,item_index=0)
    result=[]
    if engine=='dsh':
        return _decode_dsh(d,base,policy,metrics,len(raw))
    if engine == 'claude':
        message = d.get('message') or {}
        typ = d.get('type')
        if typ not in ('user', 'assistant') or message.get('role') != typ:
            return []
        content = message.get('content', '')
        blocks = content if isinstance(content, list) else [{'type':'text','text':content}]
        events = []
        # Combine the text blocks in each transcript row; keep tool pointers separate.
        text = '\n'.join(text_of(b) for b in blocks if isinstance(b, dict) and b.get('type') == 'text')
        if text.strip():
            kind = 'user' if typ == 'user' else 'final'
            clean, meta = parse_input_envelope(text) if typ == 'user' else (text, {})
            events.append({**base, 'kind':kind, 'raw_text':text, 'clean_text':clean, 'entry_type':kind, **meta})
        for block in blocks:
            if not isinstance(block, dict):
                continue
            if block.get('type') == 'tool_use' and block.get('id'):
                command = block.get('input', {})
                events.append({**base, 'kind':'tool_activity', 'call_id':block['id'],
                               'tool_name':block.get('name',''), 'command':command.get('command','') if isinstance(command, dict) else '',
                               'raw_arguments':json.dumps(command,ensure_ascii=False), 'entry_type':'tool_use'})
            if block.get('type') == 'tool_result' and block.get('tool_use_id'):
                output = text_of(block.get('content'))
                facts = output_facts(output, len(raw))
                if block.get('is_error'):
                    facts.update(status='error', error_excerpt=output)
                events.append({**base, 'kind':'tool_result', 'call_id':block['tool_use_id'], **facts})
        return [{**event, 'item_index':i} for i,event in enumerate(events)]
    if engine=='codex':
        if d.get('type')!='response_item':return []
        v=d.get('payload',{});typ=v.get('type')
        if typ=='message' and v.get('role') in ('user','assistant'):
            text=text_of(v.get('content',''));role=v['role']
            kind='user' if role=='user' else ('commentary' if v.get('phase')=='commentary' else 'final')
            if kind=='user':
                clean,env_meta=parse_input_envelope(text)
                return [{**base,'kind':kind,'raw_text':text,'clean_text':clean,'entry_type':kind,**env_meta}]
            return [{**base,'kind':kind,'raw_text':text,'clean_text':text,'entry_type':kind}]
        if typ in ('function_call','custom_tool_call'):
            return [{**base,'kind':'tool_activity','tool_name':v.get('name','tool'),'call_id':v.get('call_id',''),
                     'status':'running','output_offset':None,'output_len':None,**tool_facts(v.get('name',''),v.get('arguments',v.get('input','')))}]
        if typ in ('function_call_output','custom_tool_call_output'):
            value=v.get('output','')
            if any(k in v for k in ('exit_code','isError','error')):
                value={'text':text_of(value),**{k:v[k] for k in ('exit_code','isError','error') if k in v}}
            return [{**base,'kind':'tool_result','call_id':v.get('call_id',''),**output_facts(value,len(raw))}]
        if typ=='reasoning' and policy.include_thinking:
            text=text_of(v.get('summary',[])) # Encrypted reasoning is never decrypted.
            if text:return [{**base,'kind':'thinking','clean_text':text,'raw_text':text,'entry_type':'thinking'}]
        return []
    typ=d.get('type','');text=text_of(d.get('content',''))
    if typ=='USER_INPUT':
        clean,env_meta=parse_input_envelope(text)
        return [{**base,'kind':'user','raw_text':text,'clean_text':clean,'entry_type':'user',**env_meta}]
    if typ=='PLANNER_RESPONSE':
        calls=d.get('tool_calls') or []
        if text:result.append({**base,'kind':'commentary' if calls else 'final','clean_text':text,'raw_text':text,'entry_type':'commentary' if calls else 'final'})
        if policy.include_thinking and d.get('thinking'):
            result.append({**base,'item_index':-1,'kind':'thinking','raw_text':d['thinking'],'clean_text':d['thinking'],'entry_type':'thinking'})
        for i,call in enumerate(calls,1):
            name=call.get('name','tool');cid=call.get('call_id',call.get('id',f"agy:{base['step_index']}:{i}"))
            result.append({**base,'item_index':i,'kind':'tool_activity','call_id':cid,'tool_name':name,
                'status':'running','output_offset':None,'output_len':None,**tool_facts(name,call.get('args',call.get('arguments',{})))})
        return result
    if typ not in ('SYSTEM_MESSAGE','CHECKPOINT','CONVERSATION_HISTORY'):
        fact=output_facts((str(d.get('error',''))+'\n'+text).strip(),len(raw))
        if d.get('status')=='ERROR' or d.get('error'):fact.update(status='error',error_excerpt=(str(d.get('error',''))+' '+text).strip())
        return [{**base,'kind':'tool_result','call_id':d.get('call_id',''),'tool_name':d.get('tool_name',typ),**fact}]
    return []


def attach_output(call,output):
    value={**call,**{k:output.get(k) for k in ('status','exit_code','output_bytes','output_size_basis','tiny_output','output_text','error_excerpt')}}
    value.update(output_offset=output['byte_offset'],output_len=output['byte_len'],output_step=output.get('step_index',''),
                 output_full_offset=output.get('full_offset'),output_full_len=output.get('full_len'))
    return value


def project(event,policy,for_index=False):
    kind=event['kind']
    if kind not in policy.include_roles and not (kind=='thinking' and policy.include_thinking):return None
    if kind=='tool_activity':
        if policy.preset=='audit-1600':text=event.get('tool_name','')+' '+event.get('raw_arguments','')
        else:
            pieces=[event.get('tool_summary','')]
            if event.get('command'):pieces.append(clipped(event['command'],policy.cmd_chars))
            changes=event.get('changes',[])
            if changes:
                picked=changes[:policy.max_patch_files] if policy.max_patch_files else changes
                if policy.patch_mode=='diff_excerpt':pieces.append(clipped(event.get('raw_arguments',''),policy.entry_cap))
                else:
                    pieces.append('[patch] '+', '.join(c['path']+(f" (+{c['added_lines']}/-{c['deleted_lines'] if c['deleted_lines'] is not None else '?'})" if policy.patch_mode=='files_stats' else '') for c in picked))
                    if len(picked)<len(changes):pieces.append(f'+{len(changes)-len(picked)} files; expand --max-patch-files')
            elif event.get('targets'):pieces.append(clipped(json.dumps(event['targets'],ensure_ascii=False,separators=(',',':')),policy.cmd_chars))
            if event.get('cwd'):pieces.append('cwd='+event['cwd'])
            text=event.get('tool_name','tool')+' '+(' | '.join(x for x in pieces if x))
        status=event.get('status','running');text+=' | '+status
        if status=='error':text+=' '+clipped(event.get('error_excerpt',''),policy.error_chars)
        elif status=='ok':
            mode=policy.success_output_mode
            if mode!='none':text+=f" ({event.get('output_bytes',0)} source bytes)"
            if mode=='tiny_inline' and event.get('tiny_output') and len(event['tiny_output'])<=policy.inline_output_chars:text+=' '+event['tiny_output'].strip()
            elif mode=='excerpt':text+=' '+clipped(event.get('output_text',''),policy.inline_output_chars)
    else:text=event.get('clean_text','') if policy.strip_wrappers else event.get('raw_text','')
    text=text.strip();rendered=clipped(text,policy.entry_cap if for_index or policy.preset=='audit-1600' else 0)
    if not rendered:
        return None
    card = dict(
        text=rendered,
        sampled=int(rendered!=text),
        kind=kind,
        role='user' if kind=='user' else 'assistant' if kind in ('commentary','final') else 'tool_call' if kind=='tool_activity' and event.get('call_id') else 'tool' if kind=='tool_activity' else kind,
    )
    if kind=='user':
        card.update(
            speaker=speaker_label(event),
            input_source=event.get('input_source','user'),
            actor=event.get('actor',''),
            is_owner=int(bool(event.get('is_owner'))),
            source_ref=event.get('source_ref',''),
        )
        if event.get('input_source') == 'c2c' and event.get('c2c_provenance'):
            card['c2c_provenance'] = event['c2c_provenance']
    return card


def ranges(f,start=0):
    f.seek(start);pos=start;begin=start
    while data:=f.read(65536):
        i=0
        while (j:=data.find(b'\n',i))>=0:
            end=pos+j+1;yield begin,end-begin;begin=end;i=j+1
        pos+=len(data)


def companion_positions(path,start=0):
    positions={};end=start
    with open(path,'rb') as scanner,open(path,'rb') as reader:
        for off,n in ranges(scanner,start):
            try:
                at,length=json_pointer.locate(reader,off,n,'step_index');reader.seek(at);step=json.loads(reader.read(length))
            except (KeyError,ValueError):continue
            positions[str(step)]=(off,n);end=off+n
    return positions,end


def scan_events(path,engine,policy,start=0,line_no=0,pending=None,metrics=None,end=None):
    """Yield completed semantic activities, then still-running calls at EOF.

    AGY without native call IDs uses explicitly marked sequential associations.
    Code handles compact/full step reordering using companion step pointers.
    """
    if engine == 'opencode':
        from azimuthd.tools.history.opencode_source import scan_events as scan_sqlite
        yield from scan_sqlite(path, policy, after_seq=start, metrics=metrics)
        return
    metrics=metrics if metrics is not None else {};pending=dict(pending or {})
    path=Path(path);full=path.with_name('transcript_full.jsonl') if engine=='agy' else None
    positions,full_end=companion_positions(full) if full and full.exists() else ({},0)
    fullf=full.open('rb') if positions else None
    offset=start
    compressed=engine=='dsh'
    proc=None
    if compressed:
        # DSH persists one zstd frame per session. The decompressed stream is
        # the authoritative logical JSONL; offsets below refer to that stream.
        proc=subprocess.Popen(['zstd','-dc',str(path)],stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
        f=proc.stdout
        if start:
            f.read(start)
        end=None
    else:
        f=path.open('rb');f.seek(start);end=path.stat().st_size if end is None else end
    try:
        while True:
            raw=f.readline()
            if not raw:break
            if not raw.endswith(b'\n') or (end is not None and offset+len(raw)>end):break
            line_no+=1;metrics['bytes_read']=metrics.get('bytes_read',0)+len(raw)
            events=decode_record(raw,engine,offset,line_no,policy,metrics)
            if engine=='agy':
                step=events[0]['step_index'] if events else str(json.loads(raw).get('step_index',''))
                pos=positions.get(step)
                if pos and fullf:
                    fullf.seek(pos[0]);fullraw=fullf.read(pos[1])
                    events=decode_record(fullraw,engine,offset,line_no,policy,metrics)
                    for e in events:e.update(byte_len=len(raw),full_offset=pos[0],full_len=pos[1])
                from azimuthd.tools.process.agy_native_input import restore
                events=restore(events,path)
            for e in events:
                if e['kind']=='user' and e['clean_text'] and 'session_kind' not in metrics:
                    metrics['session_kind']=session_kind(e['raw_text'],metrics.get('mapped',False))
                if e['kind']=='tool_activity':pending[e['call_id']]=e
                elif e['kind']=='tool_result':
                    cid=e.get('call_id','')
                    if not cid and engine=='agy' and pending:
                        cid=next(iter(pending));e['pairing']='sequential_agy'
                    if cid in pending:
                        call=pending.pop(cid);activity=attach_output(call,e)
                        if e.get('pairing'):activity['pairing']=e['pairing']
                        yield activity
                    else:
                        yield {**e,'kind':'tool_activity','call_id':'','tool_name':e.get('tool_name','tool_result'),
                            'operation':'other','raw_arguments':'','orphan_result':True}
                else:yield e
            offset+=len(raw)
    finally:
        f.close()
        if proc is not None:
            try:proc.terminate();proc.wait(timeout=2)
            except (OSError,subprocess.TimeoutExpired):proc.kill()
        if fullf:fullf.close()
        metrics.update(indexed_offset=offset,line_no=line_no,full_cursor=full_end)
    yield from pending.values()


def event_at(row,policy,*,raw=None,agy_connection=None):
    """Reconstruct one indexed event (and paired return), not its entire file."""
    if row['engine'] == 'opencode':
        from azimuthd.tools.history.opencode_source import event_at as sqlite_event
        return sqlite_event(row, policy)
    r=dict(row);p=Path(r['path']);off,n=r['byte_offset'],r['byte_len']
    if r.get('engine')=='agy' and r.get('full_offset') is not None:
        p=p.with_name('transcript_full.jsonl');off,n=r['full_offset'],r['full_len']
    if raw is None:
        with logical_stream(p,r['engine']) as f:raw=read_span(f,off,n)
    events=decode_record(raw,r['engine'],r['byte_offset'],r.get('line_no',0),policy)
    if r['engine']=='agy':
        from azimuthd.tools.process.agy_native_input import restore
        events=restore(events,p,agy_connection)
    event=next((e for e in events if e['item_index']==r.get('item_index',0)),events[0] if events else None)
    if not event:return None
    if event['kind']=='tool_result':
        event={**event,'kind':'tool_activity','call_id':'','tool_name':r.get('tool_name') or event.get('tool_name','tool_result'),
               'operation':'other','raw_arguments':'','orphan_result':True}
    event.update(byte_len=r['byte_len'],full_offset=r.get('full_offset'),full_len=r.get('full_len'))
    if r.get('output_offset') is not None:
        p=Path(r['path']);off,n=r['output_offset'],r['output_len']
        if r['engine']=='agy' and r.get('output_full_offset') is not None:
            p=p.with_name('transcript_full.jsonl');off,n=r['output_full_offset'],r['output_full_len']
        with logical_stream(p,r['engine']) as f:raw=read_span(f,off,n)
        output=decode_record(raw,r['engine'],r['output_offset'],0,policy)
        if output:event=attach_output(event,{**output[0],'full_offset':r.get('output_full_offset'),'full_len':r.get('output_full_len')})
    return event
