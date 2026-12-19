"""Synthetic Slack and OneBot protocol endpoints for real provider tests."""
import base64
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
from urllib.parse import parse_qs, urlsplit

import pytest


@contextmanager
def loopback(server):
    thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


@contextmanager
def open_wire():
    state = {'slack': [], 'qq': [], 'files': {}, 'streams': {}, 'group_files': [], 'calls': [], 'lost': None, 'reliable': [], 'acks': [], 'media_bytes': {}, 'media_gets': [], 'resolutions': {}, 'voices': {}, 'truncate_media': False,'reactions':{},'qq_reactions':[]}
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, body):
            raw = json.dumps(body).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            query = parse_qs(urlsplit(self.path).query)
            path = urlsplit(self.path).path
            if path in {'/conversations.history','/conversations.replies','/files.info'}:
                p={k:v[0] for k,v in query.items()};state['calls'].append((path,p))
                if path=='/files.info':
                    return self.reply({'ok':True,'file':{k:v for k,v in state['files'][p['file']].items() if k!='bytes'}})
                rows=[m for m in [*state.get('slack_parents', []), *state['slack']] if m['channel']==p['channel'] and
                      (path!='/conversations.replies' or m.get('thread_ts')==p['ts'] or m.get('ts')==p['ts'])]
                rows = [m for m in rows if m.get('text') not in state.get('hide_slack_history', ())]
                if p.get('oldest') and p.get('latest'):rows=[m for m in rows if m['ts']==p['oldest']]
                return self.reply({'ok':True,'messages':rows[:int(p.get('limit',100))]})
            if path.startswith('/media/'):
                data = state['media_bytes'][path]
                state['media_gets'].append({'path': path, 'authorization': self.headers.get('Authorization')})
                self.send_response(200); self.send_header('Content-Type', 'application/octet-stream')
                self.send_header('Content-Length', str(len(data) + (5 if state['truncate_media'] else 0)))
                self.end_headers(); self.wfile.write(data); self.close_connection = True
                return
            if path == '/api/messages/get':
                row = next((m for m in state['qq'] if m['message_id'] == query['message_id'][0]), None)
                return self.reply({'status': 'ok' if row else 'not_found', 'message': row})
            if path == '/api/messages/query':
                offset, limit = int(query.get('offset', [0])[0]), int(query.get('limit', [100])[0])
                return self.reply({'status': 'ok', 'messages': state['qq'][offset:offset+limit], 'has_more': False})
            self.send_error(404)

        def do_POST(self):
            path = urlsplit(self.path).path
            raw = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            if path.startswith('/bytes/'):
                state['files'][path.rsplit('/', 1)[1]]['bytes'] = raw
                self.send_response(200); self.send_header('Content-Length', '0'); self.end_headers()
                return
            if self.headers.get('Content-Type','').startswith('application/x-www-form-urlencoded'):
                p={k:v[0] for k,v in parse_qs(raw.decode()).items()}
                if 'files' in p:p['files']=json.loads(p['files'])
                if 'length' in p:p['length']=int(p['length'])
            else:
                p = json.loads(raw or b'{}')
                if path in {'/conversations.history','/conversations.replies','/files.info','/files.getUploadURLExternal','/files.completeUploadExternal'}:
                    return self.reply({'ok':False,'error':'invalid_arguments','response_metadata':{'messages':['SDK wire parameter encoding required']}})
            state['calls'].append((path, p))
            if path in {'/reactions.add','/reactions.remove'}:
                active=state['reactions'].setdefault((p['channel'],p['timestamp']),set())
                if path=='/reactions.add':active.add(p['name'])
                else:active.discard(p['name'])
                return self.reply({'ok':True})
            if path=='/chat.update':
                row=next(m for m in state['slack'] if m['channel']==p['channel'] and m['ts']==p['ts']);row.update(p)
                return self.reply({'ok':True,'ts':p['ts'],'channel':p['channel']})
            if path=='/api/delivery/reaction':
                state['qq_reactions'].append(p);return self.reply({'status':'ok'})
            if path == '/chat.postMessage':
                if state.pop("reject_next_slack_post", False):
                    return self.reply({"ok": False, "error": "temporarily_unavailable"})
                ts = str(len(state['slack']) + 10) + '.000001'
                state['slack'].append({**p, 'ts': ts, 'thread_ts': p.get('thread_ts')})
                if state['lost'] == 'slack' or p.get('text') == state.get('lose_slack_reply_for', object()):
                    state.pop('lose_slack_reply_for', None)
                    state['lost'] = None; self.close_connection = True; return
                return self.reply({'ok': True, 'ts': ts, 'channel': p['channel']})
            if path in {'/conversations.history', '/conversations.replies'}:
                rows = [m for m in state['slack'] if m['channel'] == p['channel'] and
                        (path != '/conversations.replies' or m.get('thread_ts') == p['ts'] or m.get('ts') == p['ts'])]
                rows = [m for m in rows if m.get('text') not in state.get('hide_slack_history', ())]
                if p.get('oldest') and p.get('latest'):
                    rows = [m for m in rows if m['ts'] == p['oldest']]
                rows = rows[:p.get('limit', 100)]
                return self.reply({'ok': True, 'messages': rows})
            if path == '/files.getUploadURLExternal':
                file_id = 'F' + str(len(state['files']) + 1)
                state['files'][file_id] = {'id': file_id, 'name': p['filename'], 'size': p['length'], 'shares': {}}
                return self.reply({'ok': True, 'file_id': file_id, 'upload_url': base + '/bytes/' + file_id})
            if path == '/files.completeUploadExternal':
                file = state['files'][p['files'][0]['id']]
                file['shares'] = {'private': {p['channel_id']: [{'ts': '20.000001', 'thread_ts': p.get('thread_ts')}]}}
                return self.reply({'ok': True})
            if path == '/files.info':
                return self.reply({'ok': True, 'file': {k: v for k, v in state['files'][p['file']].items() if k != 'bytes'}})
            if path == '/api/controller-bridge/attachments/resolve':
                url = state['resolutions'].get((str(p['source_message_id']), p['attachment_index']))
                return self.reply({'status': 'ok', 'url': url})
            if path == '/api/controller-bridge/voice':
                data = state['voices'][(str(p['source_message_id']), p['media_index'])]
                self.send_response(200); self.send_header('Content-Type', 'audio/ogg')
                self.send_header('Content-Length', str(len(data))); self.end_headers(); self.wfile.write(data)
                return
            if path == '/api/reliable/subscribe':
                return self.reply({'status': 'ok', 'consumer_id': p['consumer_id']})
            if path == '/api/reliable/poll':
                if state['reliable']:
                    return self.reply({'status': 'event', 'consumer_id': p['consumer_id'], 'position': 7, 'message': state['reliable'][0]})
                return self.reply({'status': 'timeout', 'consumer_id': p['consumer_id']})
            if path == '/api/reliable/ack':
                state['acks'].append(p); state['reliable'].pop(0)
                return self.reply({'status': 'acknowledged', 'consumer_id': p['consumer_id'], 'acknowledged_position': p['position']})
            if path == '/api/native-mentions/send':
                assert isinstance(p['group_id'],int) and isinstance(p['source_message_id'],int)
                assert p['delivery_kind'] in {'native_result','native_message'}
                assert set(p)=={'task_id','delivery_kind','group_id','source_message_id','parts','reply_to_source'}
                if any(part.get('user_id')=='999' for part in p['parts']):
                    return self.reply({'status':'error','outcome':'rejected','error_kind':'MemberLookupError'})
                message_id=str(len(state['qq'])+100)
                visible=''.join(part.get('text','[mention]') for part in p['parts'])
                state['qq'].append({'chat_id':str(p['group_id']),'message_id':message_id,'content':visible,
                    'parts':p['parts'],'timestamp':time.time(),'metadata':{'role':'assistant','visible_text':visible,
                        'controller_task_id':p['task_id'],'controller_delivery_kind':p['delivery_kind']}})
                if state['lost']=='qq-native':state['lost']=None;self.close_connection=True;return
                return self.reply({'status':'ok','outcome':'confirmed','message_id':message_id,
                    'target':{'type':'group','id':p['group_id']},'history_recorded':True})
            if path == '/api/native-mentions/members/search':
                assert isinstance(p['group_id'],int) and p['limit']<=50
                members=[{'user_id':str(i),'nickname':'member '+str(i)} for i in range(1,101)]
                offset=int(p['cursor'] or 0);page=members[offset:offset+p['limit']];end=offset+len(page)
                return self.reply({'status':'ok','group_id':p['group_id'],'members':page,
                    'next_cursor':str(end) if end<len(members) else '', 'truncated':end<len(members)})
            if path == '/api/outbound/send':
                message_id = str(len(state['qq']) + 100)
                content = p['message'] if isinstance(p['message'], str) else '[图片]'
                reply_to = ''
                if isinstance(p['message'], list) and all(part['type'] in {'text', 'reply'} for part in p['message']):
                    content = ''.join(part.get('text', '') for part in p['message'] if part['type'] == 'text')
                    reply_to = next((str(part['message_id']) for part in p['message'] if part['type'] == 'reply'), '')
                state['qq'].append({'chat_id': str(p['target']['id']), 'message_id': message_id,
                                    'content': content, 'reply_to': reply_to, 'parts': p['message'], 'timestamp': time.time(), 'metadata': {'role': 'assistant'}})
                if state['lost'] == 'qq-text':
                    state['lost'] = None; self.close_connection = True; return
                return self.reply({'status': 'ok', 'outcome': 'confirmed', 'message_id': message_id, 'target': p['target']})
            if path == '/get_group_root_files':
                return self.reply({'status': 'ok', 'retcode': 0, 'data': {'files': state['group_files']}})
            if path == '/upload_file_stream':
                stream = state['streams'].setdefault(p['stream_id'], {'chunks': [], 'size': 0})
                if p.get('is_complete'):
                    return self.reply({'status': 'ok', 'retcode': 0, 'data': {'status': 'file_complete',
                        'stream_id': p['stream_id'], 'file_size': stream['size'], 'file_path': '/stream/' + p['stream_id']}})
                chunk = base64.b64decode(p['chunk_data']); stream['chunks'].append(chunk); stream['size'] += len(chunk)
                return self.reply({'status': 'ok', 'retcode': 0, 'data': {'status': 'chunk_received',
                    'stream_id': p['stream_id'], 'received_chunks': len(stream['chunks']), 'total_chunks': p['total_chunks']}})
            if path == '/upload_group_file':
                stream = state['streams'][p['file'].rsplit('/', 1)[1]]
                file_id = str(len(state['group_files']) + 1)
                state['group_files'].append({'file_id': file_id, 'file_name': p['name'], 'file_size': stream['size']})
                if state['lost'] == 'qq-file':
                    state['lost'] = None; self.close_connection = True; return
                return self.reply({'status': 'ok', 'retcode': 0, 'data': {'file_id': file_id}})
            self.send_error(404)
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    base = 'http://127.0.0.1:' + str(server.server_address[1])
    with loopback(server):
        yield base, state


@pytest.fixture
def wire():
    with open_wire() as endpoint:
        yield endpoint
