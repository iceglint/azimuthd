"""One-time retirement of generated Controller carriers, not per-turn writes."""
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import tomllib

from azimuthd.surfaces.qq.product.mcp_config import read_mcp_config


def replace_text(path,text):
    mode=stat.S_IMODE(path.stat().st_mode)
    fd,temp=tempfile.mkstemp(dir=path.parent,prefix='.'+path.name+'.')
    try:
        os.fchmod(fd,mode)
        with os.fdopen(fd,'w') as out:out.write(text);out.flush();os.fsync(out.fileno())
        os.replace(temp,path)
        if not os.access(path,os.R_OK):raise OSError('retired configuration is not readable by service account')
    finally:
        if os.path.exists(temp):os.unlink(temp)


def controller(server):
    return isinstance(server,dict) and any(any(namespace in str(arg) for namespace in ('qq_agent_controller', 'cortex_qq')) and '.mcp_stdio' in str(arg) for arg in server.get('args',[]))


def retire(config,binding,*,codex_home=None):
    """Preserve unrelated tools and owner-authored rules; old processes finish."""
    changed=[];roots=[Path(binding.workspace)/'.agents']
    if config.agy and config.agy.home:roots.append(Path(config.agy.home)/'.gemini/config')
    for root in dict.fromkeys(roots):
        path=root/'mcp_config.json'
        if not path.is_file():continue
        value=read_mcp_config(path);servers=value.get('mcpServers',{})
        retired=[name for name,server in servers.items() if controller(server)]
        if retired:
            for name in retired:del servers[name]
            replace_text(path,json.dumps(value,ensure_ascii=False,indent=2)+'\n');changed.append(str(path))
    if codex_home:
        path=Path(codex_home)/'config.toml'
        if path.is_file():
            text=path.read_text();value=tomllib.loads(text)
            retired={name for name,server in value.get('mcp_servers',{}).items() if controller(server)}
            if retired:
                pattern=re.compile(r'(?m)^\s*\[([^\]\n]+)\]\s*(?:#.*)?$')
                entries=list(pattern.finditer(text));spans=[]
                for index,entry in enumerate(entries):
                    try:parsed=tomllib.loads('['+entry[1]+']\n')
                    except tomllib.TOMLDecodeError:continue
                    if any(name in parsed.get('mcp_servers',{}) for name in retired):
                        spans.append((entry.start(),entries[index+1].start() if index+1<len(entries) else len(text)))
                for start,end in reversed(spans):text=text[:start]+text[end:]
                if any(controller(server) for server in tomllib.loads(text).get('mcp_servers',{}).values()):
                    raise ValueError('Controller MCP configuration was not fully retired')
                replace_text(path,text);changed.append(str(path))
    root=Path(binding.workspace)/'.agents';manifest=root/'native-agy-admissions.json'
    if manifest.is_file():
        doc=json.loads(manifest.read_text())
        if doc.get('owner')=='qq-agy-'+binding.group_id:
            for entry in doc.get('documents',[]):
                name=entry['path'];path=root/'rules'/name
                if Path(name).name!=name:raise ValueError('invalid generated rule path')
                if not path.is_file():continue
                if 'Controller-owned QQ runtime' not in path.read_text():
                    raise ValueError('generated rule was replaced; preserve and reconcile: '+str(path))
                path.unlink();changed.append(str(path))
            manifest.unlink();changed.append(str(manifest))
    return changed
