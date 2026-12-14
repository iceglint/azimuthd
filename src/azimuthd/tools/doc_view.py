#!/usr/bin/env python3
"""Read a single PDF/Markdown in place."""
import argparse
import json
from pathlib import Path
import re
import sys



def md_sections(text):
    lines=text.splitlines(keepends=True);sections=[];fence=None
    for n,line in enumerate(lines,1):
        m=re.match(r'^\s{0,3}(`{3,}|~{3,})',line)
        if m:
            token=m[1]
            if fence is None:fence=token
            elif token[0]==fence[0] and len(token)>=len(fence):fence=None
            continue
        if fence:continue
        m=re.match(r'^\s{0,3}(#{1,6})\s+(.+?)(?:\s+#+)?\s*$',line)
        if m:sections.append(dict(level=len(m[1]),title=m[2],start_line=n))
    for i,s in enumerate(sections):
        s['end_line']=next((t['start_line']-1 for t in sections[i+1:] if t['level']<=s['level']),len(lines))
        s['chars']=sum(map(len,lines[s['start_line']-1:s['end_line']]))
    return lines,sections


def pdf_module():
    try:
        import pymupdf
    except ImportError as exc:
        raise RuntimeError("PDF support requires: pip install 'azimuthd[docs]'") from exc
    return pymupdf


def pages_arg(value, total):
    pages = []
    for part in (value or f"1-{total}").split(","):
        first, sep, last = part.partition("-")
        start = int(first)
        end = int(last) if sep else start
        if not 1 <= start <= end <= total:
            raise ValueError(f"page range {part} outside 1..{total} (1-based)")
        pages.extend(range(start, end + 1))
    return list(dict.fromkeys(pages))


def pdf_outline(doc,max_depth):
    toc=[dict(level=l,title=t,page=p,page_index=p-1) for l,t,p in doc.get_toc() if l<=max_depth]
    low=[];candidates=[]
    for i,page in enumerate(doc):
        text=page.get_text()
        if len(text.strip())<20:low.append(i+1)
        if not toc:
            spans=[s for b in page.get_text('dict')['blocks'] if 'lines' in b for l in b['lines'] for s in l['spans'] if s['text'].strip()]
            sizes=sorted(s['size'] for s in spans);body=sizes[len(sizes)//2] if sizes else 12
            for line in text.splitlines():
                line=line.strip()
                m=re.match(r'^(\d+(?:\.\d+)*\.?|[IVX]+\.|Appendix\s+[A-Z])\s+([A-Z][^\n]{2,100})$',line)
                if m:
                    depth=m[1].strip('.').count('.')+1
                    if depth<=max_depth:candidates.append(dict(level=depth,title=line,page=i+1,page_index=i))
            for span in spans:
                title=span['text'].strip()
                if span['size']>body*1.25 and 4<len(title)<110 and not title.isnumeric():
                    if not any(c['title']==title and c['page']==i+1 for c in candidates):candidates.append(dict(level=1,title=title,page=i+1,page_index=i))
    return dict(page_count=len(doc),metadata=doc.metadata,toc=toc or candidates,toc_source='embedded' if toc else 'heading_candidates',scanned_or_low_text_pages=low,low_text_hint='Use doc-view render for these pages' if low else '')


def run(args):
    path=Path(args.file).expanduser().resolve(strict=True);is_pdf=path.suffix.lower()=='.pdf'
    result=dict(file=str(path),command=args.command)
    regex=re.compile(args.query if args.regex else re.escape(args.query),re.I if args.ignore_case else 0) if args.command=='search' else None
    if is_pdf:
        with pdf_module().open(path) as doc:
            if args.command=='outline':result.update(pdf_outline(doc,args.max_depth))
            elif args.command=='read':
                if args.section or args.lines:raise ValueError('--section/--lines are for Markdown; use --pages for PDF')
                chunks=[];remaining=args.max_chars
                for p in pages_arg(args.pages,len(doc)):
                    text=f'=== Page {p} / {len(doc)} (0-based: {p-1}) ===\n'+doc[p-1].get_text()
                    chunks.append(text if remaining==0 and args.max_chars==0 else text[:remaining]);remaining-=len(chunks[-1])
                    if args.max_chars and remaining<=0:break
                result.update(text='\n'.join(chunks),max_chars=args.max_chars)
            elif args.command=='search':
                hits=[]
                for i,page in enumerate(doc):
                    text=page.get_text();matches=list(regex.finditer(text))
                    if matches:
                        hits.append(dict(page=i+1,page_index=i,hit_count=len(matches),excerpts=[' '.join(text[max(0,m.start()-args.context):m.end()+args.context].split()) for m in matches[:3]]))
                    if len(hits)>=args.limit:break
                result['hits']=hits
            else:
                if args.dpi<=0:raise ValueError('--dpi must be positive')
                p=pages_arg(str(args.page),len(doc))[0];pix=doc[p-1].get_pixmap(dpi=args.dpi)
                out=Path(args.output).expanduser().resolve();pix.save(str(out))
                result.update(page=p,page_index=p-1,output=str(out),width=pix.width,height=pix.height,bytes=out.stat().st_size)
    else:
        if args.command=='render':raise ValueError('render requires a PDF')
        text=path.read_text();lines,sections=md_sections(text)
        if args.command=='outline':result.update(line_count=len(lines),chars=len(text),sections=[s for s in sections if s['level']<=args.max_depth])
        elif args.command=='read':
            if args.pages:raise ValueError('--pages is for PDF; use --section/--lines for Markdown')
            start,end=1,len(lines)
            if args.section:
                matches=[s for s in sections if args.section.casefold() in s['title'].casefold()]
                if not matches:raise ValueError('no Markdown heading matching '+args.section)
                # Return each matching section once, without overlapping child content.
                selected=[]
                for s in matches:
                    stop=s['end_line']
                    if args.shallow:stop=next((t['start_line']-1 for t in sections if t['start_line']>s['start_line']),len(lines))
                    if not selected or s['start_line']>selected[-1][1]:selected.append((s['start_line'],stop))
            else:
                if args.lines:
                    lo,sep,hi=args.lines.partition(':');start=int(lo);end=int(hi) if sep and hi else start
                    if not 1<=start<=end<=len(lines):raise ValueError(f'line range outside 1..{len(lines)}')
                selected=[(start,end)]
            body='\n'.join(''.join(lines[lo-1:hi]) for lo,hi in selected)
            result.update(line_ranges=selected,text=body[:args.max_chars] if args.max_chars else body,max_chars=args.max_chars)
        else:
            hits=[]
            for n,line in enumerate(lines,1):
                if regex.search(line):
                    stack=[]
                    for s in sections:
                        if s['start_line']>n:break
                        while stack and stack[-1]['level']>=s['level']:stack.pop()
                        stack.append(s)
                    hits.append(dict(line=n,section=' > '.join('#'*s['level']+' '+s['title'] for s in stack),text=line.rstrip(),context=''.join(lines[max(0,n-2):n+1]).rstrip()))
                if len(hits)>=args.limit:break
            result['hits']=hits
    return result


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest='command',required=True)
    for cmd in ('outline','search','read','render'):
        sp=sub.add_parser(cmd);sp.add_argument('file');sp.add_argument('--json',action='store_true')
        if cmd=='outline':sp.add_argument('--max-depth',type=int,default=3)
        if cmd=='search':
            sp.add_argument('query');sp.add_argument('--ignore-case',action='store_true');sp.add_argument('--regex',action='store_true');sp.add_argument('--context',type=int,default=140);sp.add_argument('--limit',type=int,default=25)
        if cmd=='read':
            group=sp.add_mutually_exclusive_group()
            for opt in ('pages','section','lines'):group.add_argument('--'+opt)
            sp.add_argument('--shallow',action='store_true');sp.add_argument('--max-chars',type=int,default=20000,help='0 means full selected text')
        if cmd=='render':sp.add_argument('--page',type=int,required=True);sp.add_argument('-o','--output',required=True);sp.add_argument('--dpi',type=int,default=150)
    a=p.parse_args(argv)
    try:
        if getattr(a,'max_chars',0)<0 or getattr(a,'limit',1)<1 or getattr(a,'context',0)<0:raise ValueError('limits/context must be nonnegative; --limit must be positive')
        result=run(a)
        if a.json:print(json.dumps(result,ensure_ascii=False))
        elif a.command=='read':print(result['text'])
        elif a.command=='outline':
            print(f"{result['file']} | "+(f"{result['page_count']} pages" if 'page_count' in result else f"{result['line_count']} lines, {result['chars']} chars"))
            for s in result.get('toc',result.get('sections',[])):
                loc=f"Page {s['page']} (0-based: {s['page_index']})" if 'page' in s else f"L{s['start_line']}-L{s['end_line']} | {s['chars']} chars"
                print('  '*(s['level']-1)+s['title']+' | '+loc)
            if result.get('scanned_or_low_text_pages'):print('scanned_or_low_text_pages: '+str(result['scanned_or_low_text_pages'])+'; use doc-view render')
        elif a.command=='search':
            for h in result['hits']:
                print((f"Page {h['page']} (0-based: {h['page_index']}) | {h['hit_count']} hits" if 'page' in h else f"L{h['line']} | {h['section']}")+'\n  '+' | '.join(h.get('excerpts',[h.get('context','')])))
        else:print(json.dumps(result,ensure_ascii=False))
        return 0
    except (OSError,ValueError,RuntimeError,re.error) as e:print('doc-view: '+str(e),file=sys.stderr);return 1

if __name__=='__main__':sys.exit(main())
