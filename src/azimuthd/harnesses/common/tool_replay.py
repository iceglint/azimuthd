"""Tool execution evidence for deciding whether capacity failover can replay."""
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlsplit

from azimuthd.core.edge.ports.task_wire import canonical_task_path
from azimuthd.harnesses.common.permissions import _normalize_parameters

# Programmatic native names, not ACP display titles or the UI's kind='read'.
_AGY_READS = frozenset({'read_file', 'view_file', 'view_image', 'view_file_outline',
                       'list_dir', 'find_by_name', 'grep_search', 'search_web'})
_DSH_READS = frozenset({'read_file', 'view_image', 'list_directory', 'grep_search', 'glob', 'search_web'})
_TASK_READS = frozenset({'help', 'input_images', 'view_image'})
_TASK_READ_PATHS = frozenset({'/v1/docs', '/v1/help', '/v1/history',
                             '/v1/context/history', '/v1/context/status',
                             '/v1/targets'})


def task_tool_replay_safe(name, arguments, *, failed=False):
    if name in _TASK_READS:
        return True
    if name != 'request' or not isinstance(arguments, Mapping):
        return False
    method, path = arguments.get('method'), arguments.get('path')
    if failed and ('method' not in arguments or 'path' not in arguments):
        # The registered TaskTools request requires both keyword arguments.
        # This is a binding failure, not a substring match on tool output.
        return True
    if not isinstance(method, str) or method.upper() != 'GET' or not isinstance(path, str):
        return False
    if not path.startswith('/') or path.startswith('//') or '\\' in path:
        return False
    try:
        return canonical_task_path(urlsplit(path).path) in _TASK_READ_PATHS
    except ValueError:
        return False


def named_task_tool_replay_safe(name, arguments, *, failed=False):
    if isinstance(name, str):
        for prefix in ('mcp__cortex_task__', 'mcp_cortex_task_', 'cortex_task/', 'mcp(cortex_task/'):
            if name.startswith(prefix):
                tool = name.removeprefix(prefix)
                if prefix.startswith('mcp('):
                    if not tool.endswith(')'):
                        return False
                    tool = tool[:-1]
                return task_tool_replay_safe(tool, arguments, failed=failed)
    return False


@dataclass
class _Call:
    name: str = ''
    arguments: dict | None = None
    status: str = ''
    denied: bool = False
    completed_effect: bool = False

    def replay_safe(self, reads):
        if self.completed_effect:
            return False
        if self.denied or self.name in reads:
            return True
        failed = self.status == 'failed'
        if self.name == 'call_mcp_tool' and self.arguments:
            if self.arguments.get('ServerName') != 'cortex_task':
                return False
            tool = self.arguments.get('ToolName')
            return isinstance(tool, str) and task_tool_replay_safe(
                tool, self.arguments.get('Arguments'), failed=failed)
        return named_task_tool_replay_safe(self.name, self.arguments, failed=failed)


class ToolReplay:
    """Merge sparse updates per call; a generic failure does not prove no execution."""

    def __init__(self, backend):
        self.reads = _AGY_READS if backend == 'agy' else _DSH_READS
        self.calls = {}
        self.unidentified_effect = False

    def observe(self, update, *, denied=False):
        call_id = update.get('toolCallId')
        info = update.get('tool_info')
        info = info if isinstance(info, Mapping) else {}
        name = update.get('name') or update.get('tool_name') or info.get('name')
        arguments = next((value for value in (update.get('rawInput'), update.get('args'),
                                              info.get('parameters')) if value is not None), None)
        status = update.get('status')
        if not call_id:
            # Do not let an anonymous later denial/result clear other calls.
            self.unidentified_effect |= not _Call(
                name=name if isinstance(name, str) else '',
                arguments=_normalize_parameters(arguments) if arguments is not None else None,
                status=status,
                denied=denied).replay_safe(self.reads)
            return self.has_effects
        call = self.calls.setdefault(str(call_id), _Call())
        if isinstance(name, str) and name:
            call.name = name
        if arguments is not None:
            call.arguments = _normalize_parameters(arguments)
        if status and (call.status not in {'completed', 'failed'} or status == 'completed'):
            call.status = status
        call.denied |= denied
        if call.status == 'completed':
            call.denied = False
            if call.name and (call.arguments is not None or call.name in {
                    'run_command', 'write_file', 'replace_file_content', 'multi_replace_file_content'}):
                call.completed_effect |= not call.replay_safe(self.reads)
        return self.has_effects

    @property
    def has_effects(self):
        return self.unidentified_effect or any(not call.replay_safe(self.reads)
                                               for call in self.calls.values())
