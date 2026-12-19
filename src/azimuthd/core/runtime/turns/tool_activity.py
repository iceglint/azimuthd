"""Translate native tool facts at the Cortex boundary, including old workers.

Titles are display labels, not executable input. Unknown fields remain in
raw_meta. ACP updates omit unchanged fields, so a call's latest state must
retain earlier input and identity instead of replacing them with defaults.
"""
from collections.abc import Mapping
import shlex

from azimuthd.core.edge.ports.contracts import ToolActivityEvent


OPERATIONS = {'read', 'edit', 'delete', 'move', 'search', 'execute', 'think',
              'fetch', 'switch_mode', 'delegate', 'generate', 'other'}
NATIVE_OPERATIONS = {'commandExecution': 'execute', 'fileChange': 'edit',
                     'webSearch': 'search', 'imageView': 'read',
                     'imageGeneration': 'generate', 'collabAgentToolCall': 'delegate',
                     'read_file': 'read'}
SHELL_NAMES = {'commandexecution', 'bash', 'shell', 'run_command'}
STATES = {'in_progress': 'running', 'inProgress': 'running',
          'cancelled': 'interrupted', 'canceled': 'interrupted', 'declined': 'failed'}


def _object(value):
    return value if isinstance(value, Mapping) else {}


def _first(*values):
    return next((value for value in values if value is not None), None)


def _command(value):
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)) and all(isinstance(arg, str) for arg in value):
        return shlex.join(value)
    return None


def normalize_tool_activity(event, previous=None):
    """Return a semantic tool event without mutating its native source."""
    previous = previous or {}
    result = {**previous, **event, 'kind': 'tool_activity'}
    data = _object(event.get('data'))
    update = _object(data.get('update'))
    supplied_meta = event.get('raw_meta')
    raw = _object(supplied_meta) or update or data
    prior_raw = _object(previous.get('raw_meta'))
    # ACP null, like omission, retains an earlier input/output/name.
    merged_raw = {**prior_raw, **{key:value for key,value in raw.items()
                  if value is not None or key not in {'rawInput','rawOutput','name','tool_name','tool_info'}}}
    # AGY stream-json carries native invocation facts under tool_info, unlike
    # ACP's rawInput/rawOutput. Preserve initial parameters on result-only updates.
    prior_info = _object(prior_raw.get('tool_info'))
    current_info = _object(raw.get('tool_info'))
    info = {**prior_info, **{key:value for key,value in current_info.items() if value is not None}}
    if prior_info or current_info:
        merged_raw['tool_info'] = info
    native = _object(merged_raw.get('native'))
    supplied_name = event.get('tool_name')
    if supplied_name in (None, '', 'tool', 'other', 'execute'):
        supplied_name = merged_raw.get('name') or merged_raw.get('tool_name') or info.get('name') or previous.get('tool_name') or supplied_name
    tool_name = (supplied_name or merged_raw.get('name')
                 or merged_raw.get('tool_name') or data.get('name')
                 or data.get('item_type') or previous.get('tool_name')
                 or merged_raw.get('kind') or 'tool')
    native_kind = native.get('type') or data.get('item_type') or merged_raw.get('item_type')
    operation = event.get('operation')
    if operation in (None, '', 'other'):
        operation = (NATIVE_OPERATIONS.get(native_kind)
                     or (NATIVE_OPERATIONS.get(tool_name) if not native_kind else None)
                     or (merged_raw.get('kind') if merged_raw.get('kind') in OPERATIONS-{'other'} else None)
                     or ('execute' if not native_kind and not merged_raw.get('kind') and str(tool_name).lower() in SHELL_NAMES else None)
                     or previous.get('operation') or 'other')

    native_input = _first(merged_raw.get('rawInput'), merged_raw.get('args'),
                          native.get('arguments'), info.get('parameters'))
    if native_input is None and native_kind == 'commandExecution':
        native_input = {key: native[key] for key in ('command', 'cwd') if key in native} or None
    tool_input = _first(event.get('input'), native_input, previous.get('input'))
    arguments = _object(tool_input)
    command = (_command(_first(event.get('command'), native.get('command'),
                               arguments.get('CommandLine'), arguments.get('command'), arguments.get('cmd')))
               if operation == 'execute' else None)
    if command is None and operation == 'execute' and isinstance(tool_input, str):
        command = tool_input
    # Old Codex workers provided the exact invocation as title, before the
    # semantic contract existed. Never apply this fallback to an ACP summary.
    title_hint = event.get('title')
    if (command is None and not merged_raw and title_hint != tool_name
            and str(tool_name).lower() in {'commandexecution', 'bash', 'shell'}):
        command = _command(title_hint)
    if command is None and native_kind=='commandExecution' and not native:
        command = _command(data.get('title') or merged_raw.get('title') or event.get('title'))
    command = _first(command, previous.get('command'))
    cwd = _first(event.get('cwd'), native.get('cwd'), arguments.get('cwd'),
                 arguments.get('Cwd'), arguments.get('WorkingDirectory'), previous.get('cwd'))
    output = _first(event.get('output'), merged_raw.get('rawOutput'),
                    native.get('aggregatedOutput'), native.get('result'),
                    native.get('changes') if native_kind == 'fileChange' else None,
                    native.get('error'), info.get('output'), info.get('error'))
    if output is None and isinstance(merged_raw.get('content'), list) and merged_raw['content']:
        content = merged_raw['content']
        texts = [_object(_object(part).get('content')).get('text') for part in content]
        output = {'text': ''.join(texts)} if all(isinstance(text,str) for text in texts) else content
    output = _first(output, previous.get('output'))
    if operation == 'execute' and command is not None:
        tool_input = {**_object(previous.get('input')), **_object(event.get('input')), 'command': command,
                      **({'cwd': cwd} if cwd is not None else {})}
        if output is not None:
            body = _object(output)
            text_output = _first(body.get('text'), body.get('output'), output if isinstance(output, str) else None)
            if text_output is not None:
                exit_code = _first(body.get('exit_code'), body.get('exitCode'), native.get('exitCode'))
                output = {**_object(previous.get('output')), **_object(event.get('output')), 'text': text_output,
                          **({'exit_code': exit_code} if exit_code is not None else {})}
    locations = _first(merged_raw.get('locations'), native.get('locations'))
    if locations is None and isinstance(native.get('changes'), list):
        locations = [{'path': change['path']} for change in native['changes']
                     if isinstance(change, dict) and change.get('path')]
    if locations is None:
        locations = event.get('locations') or previous.get('locations') or ()
    title = merged_raw.get('title') or event.get('title')
    if isinstance(title, (tuple, list)):
        title = _command(title) or str(title)
    generic_titles = {'Tool activity', 'tool', 'execute', 'other'}
    if not title or title in generic_titles:
        previous_title = previous.get('title')
        title = (previous_title if previous_title not in generic_titles else None) or arguments.get('toolSummary') or data.get('title')
    if not title:
        resource = _first(arguments.get('Path'), arguments.get('path'), arguments.get('TargetFile'),
                          arguments.get('NotebookPath'), arguments.get('DirectoryPath'), arguments.get('Query'))
        native_label = str(tool_name) + (' ' + str(resource) if resource is not None else '')
        title = command or native.get('command') or native_kind or merged_raw.get('kind') or native_label
    if isinstance(title, (tuple, list)):
        title = _command(title) or str(title)
    state = event.get('phase') or raw.get('status') or data.get('status') or previous.get('phase') or 'running'
    result.update(call_id=str(event.get('call_id') or merged_raw.get('toolCallId')
                               or data.get('item_id') or data.get('call_id') or previous.get('call_id') or ''),
                  tool_name=str(tool_name), title=str(title), phase=STATES.get(state, state),
                  summary=str(event.get('summary') or merged_raw.get('summary') or event.get('text')
                              or previous.get('summary') or ''),
                  operation=operation, command=command, cwd=cwd, input=tool_input, output=output,
                  locations=tuple(locations) if isinstance(locations, (list, tuple)) else ())
    result['raw_meta'] = merged_raw if merged_raw else _first(supplied_meta, previous.get('raw_meta'), {})
    return result


def tool_activity_event(text='', *, native_session_id=None, data, default_cwd=None):
    """Create the typed event used by all three native harness drivers."""
    value = normalize_tool_activity({'text': text, 'data': data})
    if value['operation']=='execute' and value['command'] is not None and value['cwd'] is None and default_cwd:
        value['cwd']=default_cwd
        value['input']={**value['input'],'cwd':default_cwd}
    return ToolActivityEvent(text=text, data=data, native_session_id=native_session_id,
        **{key: value[key] for key in ('call_id', 'tool_name', 'title', 'phase', 'summary', 'raw_meta',
                                      'operation', 'command', 'cwd', 'input', 'output', 'locations')})
