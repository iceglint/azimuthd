"""Readable projection of unified diff hunks."""
import re

SOURCE_LABELS = {'codex': 'Codex', 'agy': 'AGY'}


def diff_message(raw, source='codex'):
    """Project ordinary unified hunks as readable changes, not Git transport headers."""
    def code(body):
        fence='`'*max(3,1+max((len(x) for x in re.findall(r'`+',body)),default=0))
        return fence+'diff\n'+body.rstrip('\n')+'\n'+fence

    sections=[]
    for patch in re.split(r'(?=^diff --git )',raw,flags=re.M):
        if not patch.strip():continue
        old_path=new_path=None;old_left=new_left=0;hunks=[];current=None;valid=True;attributes=[]
        # Split on '\n' only: str.splitlines also breaks on form feeds/U+2028 inside lines.
        for source_line in re.findall(r'[^\n]*\n|[^\n]+$',patch):
            line=source_line[:-1] if source_line.endswith('\n') else source_line
            if line.startswith('\\ No newline at end of file') and current is not None:
                current['lines'].append(line);continue
            if old_left or new_left:
                prefix=line[:1]
                if prefix not in (' ','-','+'):
                    valid=False;break
                old_left-=prefix in (' ','-');new_left-=prefix in (' ','+')
                if old_left<0 or new_left<0:
                    valid=False;break
                if prefix in ('-','+'):current['lines'].append(line)
                continue
            header=re.match(r'^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@',line)
            if header:
                old_left=int(header[2] or 1);new_left=int(header[4] or 1)
                current={'old':header[1],'new':header[3],'lines':[]};hunks.append(current)
            elif not hunks and line.startswith('--- '):old_path=line[4:].split('\t',1)[0]
            elif not hunks and line.startswith('+++ '):new_path=line[4:].split('\t',1)[0]
            elif not hunks and line.startswith(('diff --git ','index ')):continue
            elif not hunks and line.startswith(('old mode ','new mode ','new file mode ',
                    'deleted file mode ','rename from ','rename to ','copy from ','copy to ',
                    'similarity index ','dissimilarity index ')):
                attributes.append(line)
            else:
                # Do not silently discard an unrecognized patch extension.
                valid=False;break
        if not valid or old_left or new_left or not hunks or not old_path or not new_path:
            sections.append(code(patch));continue
        path=old_path if new_path=='/dev/null' else new_path
        if path.startswith(('a/','b/')):path=path[2:]
        tick='`'*(1+max((len(x) for x in re.findall(r'`+',path)),default=0))
        sections.append('文件：'+tick+' '+path+' '+tick)
        if attributes:sections.append(code('\n'.join(attributes)))
        for hunk in hunks:
            if not hunk['lines']:continue
            if len(hunks)>1:
                sections.append('原第 '+hunk['old']+' 行 → 新第 '+hunk['new']+' 行')
            sections.append(code('\n'.join(hunk['lines'])))
    label=SOURCE_LABELS.get(source,str(source))
    return '自动 diff · '+label+' 原生文件变更\n\n'+'\n\n'.join(sections)
