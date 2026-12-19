"""Read explicitly selected portable exports without unpacking them onto disk."""
from contextlib import contextmanager
from hashlib import sha256
from io import TextIOWrapper
from html.parser import HTMLParser
import json
from pathlib import PurePosixPath
import re
import stat
from zipfile import ZipFile

from azimuthd.tools.history.onboard_sources.common import Message, open_binary, selected_path, timestamp, user_text

SECONDARY = {'preferences.md', 'memories.json', 'facts_and_projects.md', 'agents.md',
             'claude.md', 'user.md', 'memory.md', 'gemini.md'}


def stable(value):
    return sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:24]


@contextmanager
def members(path):
    path = selected_path(path)
    if path.suffix.casefold() != '.zip':
        paths = (sorted(path.rglob('*')) if path.is_dir() else (path,))
        def files():
            for p in paths:
                selected_path(p)
                if p.is_file():
                    yield p.name, open_binary(p)
        yield files()
        return
    with open_binary(path) as handle, ZipFile(handle) as archive:
        selected = []
        seen = set()
        for item in archive.infolist():
            name = PurePosixPath(item.filename)
            if (not name.parts or name.is_absolute() or '..' in name.parts or '\\' in item.filename
                    or stat.S_ISLNK(item.external_attr >> 16) or name in seen or ':' in name.parts[0]):
                raise ValueError('archive contains an unsafe or duplicate member')
            seen.add(name)
            if not item.is_dir():
                selected.append(item)
        yield ((item.filename, archive.open(item)) for item in selected)


def text(value):
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        return text(value.get('parts', value.get('text', '')))
    if isinstance(value, list):
        return '\n'.join(filter(None, (text(item) for item in value
                                        if not isinstance(item, dict) or item.get('type', 'text') == 'text')))
    return ''


def chatgpt(conv):
    mapping = conv['mapping']
    node = conv.get('current_node')
    if not node:
        parents = {row.get('parent') for row in mapping.values()}
        leaves = set(mapping) - parents
        if len(leaves) != 1:
            raise ValueError('ChatGPT branch has no selected leaf')
        node = next(iter(leaves))
    path, seen = [], set()
    while node:
        if node in seen or node not in mapping:
            raise ValueError('invalid ChatGPT branch')
        seen.add(node)
        row = mapping[node]
        if m := row.get('message'):
            meta = m.get('metadata') or {}
            if (not meta.get('is_visually_hidden_from_conversation') and
                    meta.get('message_type') not in {'tool', 'system', 'reasoning'} and
                    m.get('recipient', 'all') in ('all', None)):
                author = m.get('author') or {}
                channel = m.get('channel', meta.get('channel'))
                path.append(dict(id=m.get('id', node), role=author.get('role'),
                                 speaker_id=m.get('speaker_id') or meta.get('speaker_id'),
                                 author_id=m.get('author_id') or author.get('id') or meta.get('author_id'),
                                 input_modality=m.get('input_modality') or meta.get('input_modality'),
                                 text=text(m.get('content')), timestamp=m.get('create_time'),
                                 final=channel in (None, 'final') and not tool_message(m)
                                 and (m.get('end_turn') is True or
                                      ('end_turn' not in m and channel is None and 'status' not in m))))

        node = row.get('parent')
    return reversed(path)


class LegacyChat(HTMLParser):
    """Legacy ChatGPT export DOM, with no script execution or remote assets."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.chats = []
        self.chat = None
        self.message = None
        self.head = []
        self.role = ''

    def handle_starttag(self, tag, attrs):
        css = (dict(attrs).get('class') or '').split()
        label = 'conversation' if 'conversation' in css else 'message' if 'message' in css else tag
        if tag in {'meta','link','br','hr','img','input','wbr','area','source','col'}:
            if tag == 'br' and self.message is not None:
                self.message.append('\n')
            return
        self.stack.append((tag, label))
        if label == 'conversation':
            self.chat = []
        if label == 'message' and self.chat is not None:
            self.message = []
            self.role = ''
        if tag == 'h3' and self.message is not None:
            self.head = []

    def handle_endtag(self, tag):
        if tag == 'h3' and self.message is not None:
            self.role = ''.join(self.head).strip().casefold()
        while self.stack and self.stack[-1][0] != tag:
            if not any(t == tag for t, _ in self.stack):
                return
            self.stack.pop()
        label = self.stack.pop()[1] if self.stack else None
        if label == 'message' and self.message is not None:
            self.chat.append(dict(role=self.role, text=''.join(self.message).strip()))
            self.message = None
        if label == 'conversation' and self.chat is not None:
            self.chats.append(self.chat)
            self.chat = None

    def handle_data(self, data):
        tags = {tag for tag, _ in self.stack}
        if self.message is not None and not tags & {'script', 'style'}:
            (self.head if 'h3' in tags else self.message).append(data)


def structured_markdown(raw):
    # Bare speaker labels are ordinary prose. Portable Markdown uses standalone
    # speaker headings, outside fenced/code/quoted content.
    rows, fence = [], None
    for line in raw.splitlines():
        marker = re.match(r'^ {0,3}(`{3,}|~{3,})(.*)$', line)
        if marker:
            run, rest = marker.groups()
            if fence is None:
                fence = run
            elif run[0] == fence[0] and len(run) >= len(fence) and not rest.strip():
                fence = None
        heading = re.fullmatch(r'#{1,6} (Owner|User|Assistant|Collaborator):?[ \t]*', line)
        if not fence and heading:
            rows.append(dict(role=heading[1].casefold(), lines=[]))
        elif rows:
            rows[-1]['lines'].append(line)
        elif line.strip():
            return []
    return [dict(role=r['role'], text='\n'.join(r['lines']).strip()) for r in rows]


def tool_message(row):
    meta = row.get('metadata') or {}
    return any(obj.get(k) for obj in (row, meta) for k in
               ('tool_calls', 'tool_call_id', 'function_call', 'is_tool_call'))


def finished(row):
    if (row.get('channel', (row.get('metadata') or {}).get('channel')) not in (None, 'final')
            or tool_message(row)):
        return False
    if 'end_turn' in row and row['end_turn'] is not True:
        return False
    if row.get('status') not in (None, 'finished_successfully', 'completed'):
        return False
    return row.get('final', True) is True


def normalize(rows, *, owned, speakers, single_user=False):
    identities = {r[k] for r in rows if r.get('role', r.get('sender')) in ('user','human','owner')
                  for k in ('speaker_id','author_id') if isinstance(r.get(k), str) and r[k]}
    single_user = single_user and not (identities - set(speakers)) and not any(
        r.get('role', r.get('sender')) in ('collaborator', 'other') for r in rows)
    out, owner_turn = [], 0
    for i, row in enumerate(rows, 1):
        role = row.get('role') or row.get('sender')
        ids = [row[k] for k in ('speaker_id','author_id') if row.get(k)]
        matched = bool(ids) and all(isinstance(ident, str) and ident in speakers for ident in ids)
        body = text(row.get('text') or row.get('content'))
        if role in ('user','human','owner'):
            # An arbitrary "owner" role in an export is not an identity binding.
            owner_turn = i if (matched if ids else owned and single_user) else 0
            kind = 'user'
            body = user_text(body)
        elif role == 'assistant' and finished(row):
            kind = 'final'
        else:
            if role in ('collaborator','other','human'):
                owner_turn = 0
            continue
        if owner_turn and body:
            ts = timestamp(row.get('timestamp') or row.get('created_at'))
            out.append(Message(str(row.get('id') or row.get('uuid') or i), kind, body, ts, owner_turn,
                               (ids[0] if ids else 'owner') if kind == 'user' else '',
                               row.get('input_modality') == 'voice_asr' and kind == 'user', not ts))
    return out


def documents(stream, *, jsonl=False):
    """Yield top-level records and nested conversation records incrementally."""
    if jsonl:
        yield from (json.loads(line) for line in stream if line.strip())
        return
    wrapper = TextIOWrapper(stream, encoding='utf-8-sig')
    pending = ''
    decoder = json.JSONDecoder()

    def fill():
        nonlocal pending
        extra = wrapper.read(16384)
        pending += extra
        return bool(extra)

    def peek():
        nonlocal pending
        while not (pending := pending.lstrip()) and fill():
            pass
        return pending[:1]

    def take(token):
        nonlocal pending
        if peek() != token:
            raise ValueError('invalid or truncated export structure')
        pending = pending[1:]

    def value():
        nonlocal pending
        peek()
        while True:
            try:
                item, end = decoder.raw_decode(pending)
            except ValueError:
                if not fill():
                    raise ValueError('truncated or invalid export record') from None
                continue
            if end == len(pending) and fill():
                continue
            pending = pending[end:]
            return item

    def records():
        take('[')
        if peek() != ']':
            while True:
                yield value()
                if peek() != ',':
                    break
                take(',')
        take(']')

    if not peek():
        return
    if peek() == '[':
        yield from records()
    elif peek() == '{':
        take('{')
        fields, nested = {}, False
        if peek() != '}':
            while True:
                key = value()
                if not isinstance(key, str):
                    raise ValueError('invalid export key')
                take(':')
                if key == 'conversations' and peek() == '[':
                    if nested:
                        raise ValueError('duplicate conversations array')
                    nested = True
                    for conv in records():
                        yield {'conversations': [conv], 'format': fields.get('format')}
                else:
                    fields[key] = value()
                if peek() != ',':
                    break
                take(',')
        take('}')
        if not nested:
            yield fields
    else:
        yield value()
    if peek():
        raise ValueError('trailing content after export')


def sessions(path, *, namespace, owned=False, speakers=()):
    path = selected_path(path)
    candidates = []
    counts = {'unrecognized_members': 0}
    def read():
        dot_bundle = False
        if path.suffix.casefold() == '.zip':
            with open_binary(path) as handle, ZipFile(handle) as archive:
                if 'manifest.json' in archive.namelist():
                    with archive.open('manifest.json') as manifest:
                        header = json.load(manifest)
                    dot_bundle = isinstance(header, dict) and any(
                        header.get(key) == 'dot-personal-export-v1' for key in ('format','schema','version'))
        with members(path) as streams:
            for name, stream in streams:
                with stream:
                    leaf = PurePosixPath(name).name.casefold()
                    suffix = PurePosixPath(name).suffix.casefold()
                    if leaf == 'manifest.json':
                        continue
                    if suffix not in {'.json','.jsonl','.md','.txt','.html'}:
                        continue
                    if leaf in SECONDARY:
                        for line in stream:
                            t = line.decode('utf-8').strip().lstrip('#- ').strip()
                            if t:
                                candidates.append({'text': t, 'source': leaf})
                        continue
                    if suffix == '.html':
                        if leaf != 'chat.html':
                            continue
                        parser = LegacyChat()
                        import codecs
                        decoder = codecs.getincrementaldecoder('utf-8')()
                        def completed():
                            for rows in parser.chats:
                                yield 'chatgpt-html', f'{namespace}:{stable(rows)}', normalize(
                                    rows, owned=owned, speakers=speakers, single_user=True)
                            parser.chats.clear()
                        while chunk := stream.read(16384):
                            parser.feed(decoder.decode(chunk))
                            yield from completed()
                        parser.feed(decoder.decode(b'', final=True))
                        parser.close()
                        yield from completed()
                        continue
                    if suffix in {'.md','.txt'}:
                        raw = stream.read().decode('utf-8')
                        rows = structured_markdown(raw)
                        if rows:
                            yield 'portable-text', f'{namespace}:{stable(rows)}', normalize(
                                rows, owned=owned, speakers=speakers, single_user=not any(
                                    r['role'] == 'collaborator' for r in rows))
                        elif raw.strip():
                            candidates.append({'text': raw.strip(), 'source': leaf})
                        continue
                    payload = documents(stream,jsonl=suffix == '.jsonl')
                    for root in payload:
                        collection = (root.get('conversations', [root]) if isinstance(root, dict) else root)
                        if not isinstance(collection, list):
                            counts['unrecognized_members'] += 1
                            continue
                        for conv in collection:
                            if not isinstance(conv, dict):
                                continue
                            if 'mapping' in conv:
                                kind, rows, single = 'chatgpt', list(chatgpt(conv)), conv.get('single_user', True) is True
                            elif 'chat_messages' in conv:
                                kind, rows, single = 'claude-export', conv['chat_messages'], conv.get('single_user', True) is True
                            elif 'messages' in conv:
                                dot = dot_bundle or (root.get('format') if isinstance(root, dict) else None) == 'dot-personal-export-v1'
                                kind, rows = ('dot' if dot else 'portable'), conv['messages']
                                single = conv.get('single_user') is True
                            else:
                                counts['unrecognized_members'] += 1
                                continue
                            native = str(conv.get('conversation_id') or conv.get('id') or conv.get('uuid') or stable(rows))
                            yield kind, f'{namespace}:{stable(native)}', normalize(rows, owned=owned, speakers=speakers,
                                                                           single_user=single)
    return read(), candidates, counts
