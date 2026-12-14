"""Create a thread's entry in a channel Goal Canvas after an explicit owner command.

Publication journals reconcile uncertain writes; their locks serialize entries in
one Canvas. They do not change channel/session policy or read model notifications.
"""
import json
from contextlib import ExitStack
from pathlib import Path
import re
import time
from urllib.parse import urlsplit

from azimuthd.core.atomic_config import write_json
from azimuthd.core.config_guard import config_lock, require_service_user
from azimuthd.surfaces.slack.runtime_paths import PROJECT_DATA, RUNTIME_ROOT
from azimuthd.surfaces.slack.ops.slack_actions import ActionError, connect
from azimuthd.surfaces.slack.automation.thread_goals import Canvas, KEY

BASE = PROJECT_DATA / 'thread-goal-poc' / 'entries'
UNCERTAIN = {'outcome_unknown', 'fatal_error', 'internal_error', 'unconfirmed_response'}


class PublicationError(Exception):
    def __init__(self, stage, cause):
        self.stage, self.cause = stage, cause
        super().__init__(f'{stage}: {type(cause).__name__}: {str(cause)[:220]}')


def content(api, canvas_id):
    return api.call('api_call', api_method='canvases.getContent',
                    json={'canvas_id': canvas_id, 'content_type': 'markdown'})['content']


def entry_present(markdown, entry):
    controls = re.findall(r'(?m)^\s*[-*+] \[[ xX]\]\s+' +
                          re.escape(entry['control_label']) + r'\s*$', markdown)
    if len(controls) > 1:
        raise ValueError('duplicate Canvas entry; no automatic continuation')
    return len(controls) == 1 and entry['thread_url'] in markdown and entry['status_label'] in markdown


def workspace_url(api, team):
    identity = getattr(api, 'identity', None) or api.call('auth_test')
    if identity.get('team_id') != team:
        raise ValueError('Slack workspace identity mismatch')
    url = urlsplit(identity.get('url') or '')
    if (url.scheme != 'https' or not url.hostname or not url.hostname.endswith('.slack.com')
            or url.netloc != url.hostname or url.path not in ('', '/') or url.query or url.fragment):
        raise ValueError('Slack did not confirm a workspace URL')
    return f'https://{url.netloc}'


def canvas_url(api, team, canvas_id):
    file = api.call('files_info', file=canvas_id)['file']
    return file.get('permalink') or f'{workspace_url(api, team)}/docs/{team}/{canvas_id}'


def thread_url(api, team, channel, stamp):
    try:
        link = api.call('chat_getPermalink', channel=channel, message_ts=stamp).get('permalink')
    except ActionError:
        link = None
    return link or f"{workspace_url(api, team)}/archives/{channel}/p{stamp.replace('.', '')}"


def ensure_entry(cfg, store, key, task, *, api=None, base=None):
    """Only called for !goal/!goal start, after owner and canonical thread checks."""
    match = KEY.fullmatch(key)
    if not match or match[1] != cfg['team_id'] or task['sender'] != cfg['owner_user_id']:
        raise PublicationError('authorization', ValueError('owner thread required'))
    existing = store.get(key)
    if existing and existing.get('canvas_id'):
        if existing['owner'] != cfg['owner_user_id']:
            raise PublicationError('authorization', ValueError('Goal owner mismatch'))
        if not existing.get('canvas_url'):
            try:
                require_service_user(RUNTIME_ROOT)
                url = canvas_url(api or connect(), match[1], existing['canvas_id'])
                return store.mutate(key, lambda row: {**row, 'canvas_url': url},
                                    expected_version=existing['version'])
            except Exception as exc:
                raise PublicationError('canvas_url', exc) from exc
        return existing
    stage = 'preflight'
    try:
        require_service_user(RUNTIME_ROOT)
        api = api or connect()
        api.require('canvases:read', 'canvases:write', 'files:read')
        channel = api.resolve(match[2])
        members = api.call('conversations_members', channel=match[2], limit=1000)
        if (not channel.get('is_member') or not channel.get('is_private') or
                members.get('response_metadata', {}).get('next_cursor') or
                set(members['members']) != {cfg['owner_user_id'], cfg['bot_user_id']}):
            raise ValueError('POC Canvas control requires a private channel containing only owner and bot')
        base = Path(base or BASE)
        base.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = base / f'{match[1]}-{match[2]}.json'
        with config_lock(path), ExitStack() as locks:
            board = json.loads(path.read_text()) if path.exists() else {
                'team': match[1], 'channel': match[2], 'owner': cfg['owner_user_id'],
                'title': '持续任务 · ' + channel['name'], 'started_at': time.time(),
                'phase': 'prepared', 'entries': {}}
            if (board['team'], board['channel'], board['owner']) != (
                    match[1], match[2], cfg['owner_user_id']):
                raise ValueError('Canvas publication identity changed')
            def save():
                write_json(path, board)
            stage = 'canvas_create'
            if not board.get('canvas_id'):
                tabs = channel.get('properties', {}).get('tabs', [])
                existing_canvases = {t.get('data', {}).get('file_id') for t in tabs if t.get('type') == 'canvas'} - {None}
                if board['phase'] != 'create_unknown' and len(existing_canvases) == 1:
                    # Free Slack permits one Canvas tab per channel. Append to it,
                    # including when it already holds unrelated owner content.
                    board['canvas_id'] = existing_canvases.pop()
                    board['adopted_existing'] = True
                    board['phase'] = 'adopted'; save()
                elif board['phase'] == 'create_unknown':
                    # An uncertain result is resolved by reads, never a second create.
                    files = api.call('files_list', types='canvas', channel=match[2], user=cfg['bot_user_id'],
                                     ts_from=int(board['started_at']) - 2, count=1000)
                    if files.get('paging', {}).get('pages', 1) > 1:
                        raise ValueError('Canvas reconciliation listing incomplete; no duplicate creation')
                    candidates = [f['id'] for f in files['files'] if f.get('title') == board['title']]
                    if len(candidates) != 1:
                        raise ValueError('uncertain Canvas creation cannot be uniquely reconciled; no retry')
                    board['canvas_id'] = candidates[0]
                else:
                    board['phase'] = 'create_unknown'; save()
                    try:
                        board['canvas_id'] = api.call('api_call', api_method='canvases.create', json={
                            'title': board['title'], 'channel_id': match[2], 'document_content': {
                                'type': 'markdown', 'markdown': '# 持续任务\n\n'
                                '每个条目对应一个显式启用 Goal 模式的 thread。\n\n'
                                '在 thread 输入 `!goal` 后发送任务；取消勾选或输入 `!goal pause`，'
                                '当前回合结束后停止自动推进。主频道和其他 thread 不自动启用。\n'}})['canvas_id']
                    except ActionError as exc:
                        if exc.result['error'] not in UNCERTAIN:
                            board['phase'] = 'create_rejected'; save()
                        raise
                board['phase'] = 'created'; save()
            locks.enter_context(Canvas(cfg, store, key).lock({'canvas_id': board['canvas_id']}))
            # Preserve the legacy POC's unnumbered control when new numbered
            # entries share its Canvas; contains_text alone would be ambiguous.
            stage = 'legacy_control_binding'
            for old_key, old in store.read()['threads'].items():
                if old.get('canvas_id') != board['canvas_id'] or old.get('control_section') or old.get('control_label'):
                    continue
                sections = api.call('api_call', api_method='canvases.sections.lookup', json={
                    'canvas_id': board['canvas_id'], 'criteria': {'contains_text': '允许自动推进'}})['sections']
                if len(sections) != 1:
                    raise ValueError('legacy Canvas control cannot be uniquely bound before append')
                store.mutate(old_key, lambda row: {**row, 'control_section': sections[0]['id']},
                             expected_version=old['version'])
            if any(r.get('canvas_id') == board['canvas_id'] and not r.get('control_label')
                   for r in store.read()['threads'].values()):
                # Update only our original trial's scope sentence; unrelated
                # Canvas content remains intact when a channel Canvas is reused.
                intro = api.call('api_call', api_method='canvases.sections.lookup', json={
                    'canvas_id': board['canvas_id'], 'criteria': {'contains_text': '本页只控制'}})['sections']
                if len(intro) == 1:
                    api.call('api_call', api_method='canvases.edit', json={'canvas_id': board['canvas_id'],
                        'changes': [{'operation': 'replace', 'section_id': intro[0]['id'], 'document_content': {
                            'type': 'markdown', 'markdown': '本页每个条目控制对应的 thread。取消相应勾选可以关闭后续自动推进。'
                            '主频道和未启用的 thread 保持原行为。'}}]})
            stage = 'entry_create'
            markdown = content(api, board['canvas_id'])
            entry = board['entries'].get(key)
            if entry is None:
                # A Canvas may be tabbed in more than one channel. Allocate from
                # its visible entries under the Canvas lock, not channel-local counts.
                numbers = [int(n) for n in re.findall(r'允许自动推进（任务 (\d+)）', markdown)]
                numbers += [e['number'] for e in board['entries'].values()]
                number = max(numbers, default=0) + 1
                entry = {'number': number, 'phase': 'prepared', 'source_event': task['event_id'],
                         'thread_url': thread_url(api, *match.groups()),
                         'control_label': f'允许自动推进（任务 {number}）',
                         'status_label': f'任务 {number} 状态：'}
                board['entries'][key] = entry; save()
            if not entry_present(markdown, entry):
                if entry['phase'] in ('append_unknown', 'verified'):
                    raise ValueError('Canvas entry write uncertain or entry removed; no blind duplicate append')
                entry['phase'] = 'append_unknown'; save()
                try:
                    api.call('api_call', api_method='canvases.edit', json={'canvas_id': board['canvas_id'],
                        'changes': [{'operation': 'insert_at_end', 'document_content': {'type': 'markdown',
                            'markdown': f"\n## [任务 {entry['number']} · 打开 thread]({entry['thread_url']})\n\n"
                            f"- [ ] {entry['control_label']}\n\n{entry['status_label']}等待启用。\n"}}]})
                except ActionError as exc:
                    if exc.result['error'] not in UNCERTAIN:
                        entry['phase'] = 'append_rejected'; save()
                    raise
            stage = 'entry_readback'
            if not entry_present(content(api, board['canvas_id']), entry):
                raise ValueError('Canvas entry did not read back')
            # Verify a distinct heading before binding this thread to its entry.
            headers = api.call('api_call', api_method='canvases.sections.lookup', json={
                'canvas_id': board['canvas_id'], 'criteria': {
                    'contains_text': f"任务 {entry['number']} · 打开 thread", 'section_types': ['any_header']}})['sections']
            if len(headers) != 1:
                raise ValueError('Canvas entry heading missing or ambiguous')
            controls = api.call('api_call', api_method='canvases.sections.lookup', json={
                'canvas_id': board['canvas_id'], 'criteria': {'contains_text': entry['control_label']}})['sections']
            if len(controls) != 1:
                raise ValueError('Canvas entry control missing or ambiguous')
            url = canvas_url(api, match[1], board['canvas_id'])
            section_id = headers[0]['id']
            entry.update(phase='verified', section_id=section_id, canvas_url=url)
            save()
            stage = 'thread_binding'
            existing = store.get(key)
            if existing and existing.get('canvas_id') not in (None, board['canvas_id']):
                raise ValueError('thread Canvas binding changed during publication')
            return store.configure(key, cfg['owner_user_id'], canvas_id=board['canvas_id'],
                canvas_url=entry['canvas_url'], canvas_section=section_id,
                control_section=controls[0]['id'],
                control_label=entry['control_label'], status_label=entry['status_label'],
                thread_url=entry['thread_url'], source_request=task.get('message_ts', ''),
                source_event=task['event_id'], engine='review', allow_native_trial=False)
    except PublicationError:
        raise
    except Exception as exc:
        raise PublicationError(stage, exc) from exc
