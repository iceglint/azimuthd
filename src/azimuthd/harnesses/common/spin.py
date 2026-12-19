"""Incremental native observations; never persist tool arguments or output."""
import json
import re
from pathlib import Path


def outcome(command, output, *, native_command=False):
    parts = [output] if isinstance(output, str) else [
        part.get('text', '') for part in output if isinstance(part, dict)]
    failed = False
    # Only trust the native command envelope for exact no-progress evidence.
    direct = re.fullmatch(r'(?:Chunk ID: [^\n]+\n)?Wall time: [\d.]+ seconds\n'
                          r'Process exited with code (-?\d+)\n(?:Original token count: \d+\n)?Output:\n(.*)',
                          output, re.S) if isinstance(output, str) else None
    if direct:
        failed = int(direct[1]) != 0
        return tool(command, failed, (direct[1], direct[2]) if native_command else None)
    for part in parts:
        if not isinstance(part, str):
            continue
        if part.startswith(('Script failed', 'Script error')):
            failed = True
        if not part.startswith(('{', '[')):
            continue
        try:
            obj = json.loads(part)
        except (ValueError, RecursionError):
            continue
        for item in obj if isinstance(obj, list) else [obj]:
            if not isinstance(item, dict):
                continue
            value = item.get('value', item.get('result', item))
            if isinstance(value, dict) and type(value.get('exit_code')) is int and value['exit_code']:
                failed = True
    return tool(command, failed, None)


def tool(command, failed, result):
    return {'failed': failed, 'signature': hash((command, result)) if failed and command else None,
            'exact': result is not None}


def samples(row, pending):
    p = row['payload']
    kind = p.get('type')
    if row['type'] == 'event_msg' and kind == 'token_count' and p.get('info'):
        info = p['info']
        yield {'tokens': info['last_token_usage']['input_tokens'], 'window': info.get('model_context_window'),
               'total': info['total_token_usage']['total_tokens']}
    if row['type'] != 'response_item':
        return
    if kind in ('function_call', 'custom_tool_call'):
        args = p.get('input', p.get('arguments'))
        native_command = kind == 'function_call' and p.get('name') == 'exec_command'
        if native_command:
            try:
                args = json.dumps(json.loads(args), sort_keys=True)
            except (TypeError, ValueError):
                native_command = False
        pending[p['call_id']] = hash((p.get('name'), args)), native_command
    if kind in ('function_call_output', 'custom_tool_call_output'):
        cmd = pending.pop(p['call_id'], None)
        if cmd is not None:
            yield dict(outcome(cmd[0], p['output'], native_command=cmd[1]), call_id=p['call_id'])


class NativeSamples:
    """One source per turn. Ignore any older or foreign task in the same rollout."""
    def __init__(self, path):
        self.pending = {}
        self.seen = set()
        self.starts = {}
        self.task = None
        self.path = Path(path) if path else None
        if self.path:
            try:
                self.offset = self.path.stat().st_size
            except FileNotFoundError:
                self.offset = 0
            except OSError:
                self.path = None

    def read(self, turn, method, params, receipt=None):
        # A completion (or rollout flush) after a steer proves nothing about
        # when the call started. Only ordered native starts can prove that.
        if method == 'item/started':
            item = params.get('item') or {}
            if params.get('turnId') == turn and item.get('type') == 'commandExecution' and item.get('id'):
                self.starts.setdefault((turn, item['id']), receipt)
            return
        for sample in self._read(turn, method, params):
            if 'failed' in sample:
                start = self.starts.pop((turn, sample.pop('call_id', None)), None)
                if not receipt or start != receipt:
                    sample['exact'] = False
            yield sample

    def _read(self, turn, method, params):
        if self.path:
            try:
                with self.path.open('rb') as stream:
                    stream.seek(self.offset)
                    for line in stream:
                        if not line.endswith(b'\n'):
                            break
                        self.offset += len(line)
                        try:
                            row = json.loads(line)
                            p = row['payload']
                            if row['type'] == 'event_msg' and p.get('type') == 'task_started':
                                self.pending.clear()
                                self.task = p.get('turn_id')
                            if self.task == turn:
                                yield from samples(row, self.pending)
                        except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
                            continue
            except OSError:
                pass
            return
        if method == 'thread/tokenUsage/updated':
            usage = params.get('tokenUsage') or {}
            yield {'tokens': (usage.get('last') or {}).get('inputTokens'),
                   'total': (usage.get('total') or {}).get('totalTokens'),
                   'window': usage.get('modelContextWindow')}
        if method == 'item/completed':
            item = params.get('item', {})
            if item.get('type') not in {'commandExecution', 'fileChange', 'mcpToolCall', 'dynamicToolCall'}:
                return
            key = (turn, item.get('id'))
            if key in self.seen or not key[1]:
                return
            self.seen.add(key)
            failed = item.get('status') == 'failed' or bool(item.get('exitCode'))
            output = item.get('aggregatedOutput')
            exact = (item.get('exitCode'), output) if isinstance(output, str) else None
            yield dict(tool(str(item.get('command') or ''), failed, exact), call_id=key[1])
