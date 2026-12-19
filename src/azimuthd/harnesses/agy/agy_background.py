"""Read AGY 1.4.x background continuations from its existing native database.

ACP v1 stops streaming when session/prompt returns, but AGY can start more
model work from a native task_notification. No prompt replay, transcript export
or second persistent ledger is needed. Only public answers and tool metadata
are decoded; planner reasoning is never projected.
"""
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
import json
import re
import sqlite3

from azimuthd.harnesses.agy.agy_acp import AgyAcpError, _native_retry_error, _project_error_steps, query_agy_steps_after_boundary
from azimuthd.harnesses.common.common import MARKER


def fields(data):
    """Small protobuf wire reader for the native records (unknown fields skipped)."""
    data = bytes(data or b'')
    pos = 0

    def varint():
        nonlocal pos
        value = 0
        for shift in range(0, 70, 7):
            if pos >= len(data):
                raise ValueError('truncated native record')
            byte = data[pos]; pos += 1
            value |= (byte & 127) << shift
            if byte < 128:
                return value
        raise ValueError('invalid native varint')

    while pos < len(data):
        key = varint(); number, wire = key >> 3, key & 7
        if not number:
            raise ValueError('invalid native field')
        if wire == 0:
            value = varint()
        elif wire in (1, 2, 5):
            size = varint() if wire == 2 else (8 if wire == 1 else 4)
            if pos + size > len(data):
                raise ValueError('truncated native field')
            value = data[pos:pos + size]; pos += size
        else:
            raise ValueError('unsupported native wire type')
        yield number, wire, value


def blob(data, number):
    return next((v for n, w, v in fields(data) if n == number and w == 2), b'')


def tool_replay_update(index, status, metadata, call_id=None):
    # Native StepMetadata.tool_call: invocation ID, name, JSON arguments.
    # This stays inside the harness; never attach the arguments to progress.
    tool = blob(metadata or b'', 4)
    return {
        'toolCallId': call_id or blob(tool, 1).decode('utf-8') or f'step-{index}',
        'name': blob(tool, 2).decode('utf-8'),
        'rawInput': blob(tool, 3).decode('utf-8') or None,
        'status': ('completed' if status == 3 else
                   'failed' if status in (6, 7, 12) else 'in_progress'),
    }


def native_tool_rows(database, boundary):
    path = Path(database)
    if not path.is_file():
        return []
    cutoff = boundary if boundary is not None else -1
    with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=2)) as db:
        cols = {r[1] for r in db.execute('PRAGMA table_info(steps)')}
        if cols and 'metadata' not in cols:
            rows = db.execute(
                'SELECT idx,status FROM steps WHERE step_type=132 AND idx>? ORDER BY idx',
                (cutoff,),
            ).fetchall()
            return [(idx, status, b'') for idx, status in rows]
        return db.execute(
            'SELECT idx,status,metadata FROM steps WHERE step_type=132 AND idx>? ORDER BY idx',
            (cutoff,),
        ).fetchall()


def public_response(payload):
    # Step.planner_response (20), PlannerResponse.response (1). Field 3 is
    # thinking: deliberately do not decode it, even when response is empty.
    return blob(blob(payload, 20), 1).decode('utf-8')


def planner_has_tool_calls(payload) -> bool:
    """True when Step.planner_response (20) carries tool_calls (field 7)."""
    return any(n == 7 for n, _, _ in fields(blob(payload, 20)))


def rejected_task_generation(database, boundary):
    """Identify a terminal stream rejection *before* native tool execution.

    A Task API HTTP error would instead have a tool step (132). Never match
    arbitrary error text from a tool, an old failure, or a later user input.
    """
    if boundary is None:
        return False
    rows = query_agy_steps_after_boundary(
        database, boundary, 'idx,step_type,status,step_payload', 'ORDER BY idx DESC LIMIT 2')
    if not rows or len(rows) != 2:
        return False
    (_, kind, _, error), (_, planner, status, payload) = rows
    if kind != 17 or planner != 15 or status != 7:
        return False
    try:
        message = blob(blob(blob(error, 24), 3), 2)
        if not message.startswith(b'INVALID_ARGUMENT (code 400)'):
            return False
        for key, wire, call in fields(blob(payload, 20)):
            if key != 7 or wire != 2:
                continue
            name = blob(call, 2)
            if name in (b'mcp_cortex_task_request', b'mcp__cortex_task__request'):
                return True
            if name == b'call_mcp_tool':
                args = json.loads(blob(call, 3))
                if (isinstance(args, dict) and args.get('ServerName') == 'cortex_task'
                        and args.get('ToolName') == 'request'):
                    return True
    except (ValueError, RecursionError):
        pass
    return False


def cancelled_schedule(payload):
    """A cancelled or early-cancelled native timer deliberately has no completion message."""
    wrapped = blob(blob(blob(payload, 140), 2), 6)
    return (blob(wrapped, 1) == b'type.googleapis.com/exa.cortex.core.tools.Schedule'
            and blob(blob(wrapped, 2), 2) in (b'cancelled_early', b'cancelled'))


def native_error(payload, index):
    # Step.error (24), Error.error (3). Only the concise public error is
    # projected, not request headers, raw backend bodies or planner contents.
    error = blob(blob(payload, 24), 3)
    message = (blob(error, 2) or blob(error, 9) or blob(error, 1)).decode('utf-8')
    return AgyAcpError('native_execution_failed',
                       detail=f'AGY native step {index}: ' + (message or 'execution failed'),
                       status='FAILED', finished_reason='error')


def file_edit(payload):
    """The same native FileEdit evidence used by AGY's ACP diff projection."""
    result = blob(blob(payload, 140), 2)
    wrapped = blob(result, 6)
    if blob(wrapped, 1) != b'type.googleapis.com/exa.cortex.core.tools.FileEdit':
        return None
    edit = blob(wrapped, 2)
    path = blob(edit, 2).decode('utf-8')
    old, new = [], []
    for number, wire, section in fields(blob(edit, 3)):
        if number != 3 or wire != 2:
            continue
        for n, w, line in fields(section):
            if n != 3 or w != 2:
                continue
            operation = next((v for f, k, v in fields(line) if f == 2 and k == 0), 0)
            text = blob(line, 1).decode('utf-8') + '\n'
            if operation in (2, 3): old.append(text)
            if operation in (1, 3): new.append(text)
    edit_kind = next((v for n, w, v in fields(edit) if n == 1 and w == 0), 0)
    return {'type': 'diff', 'path': path,
            'oldText': None if edit_kind == 1 else ''.join(old),
            'newText': ''.join(new)} if path else None


@dataclass
class Snapshot:
    background: bool = False
    settled: bool = False
    responses: tuple = ()
    tools: tuple = ()
    changes: tuple = ()
    last_response: tuple | None = None
    pending_tasks: bool = False
    final_step_indices: frozenset = frozenset()
    step_covered: dict = field(default_factory=dict)
    terminal_response: tuple[int, str] | None = None


class NativeBackground:
    def __init__(self, database, boundary):
        self.database = Path(database)
        self.cursor = boundary if boundary is not None else -1
        self.boundary = self.cursor
        self.waiting = set()
        self.tasks = {}
        self.notified = set()
        self.no_notification = set()
        self.notification_index = -1
        self.responses = set()
        self.tool_call_responses = set()
        self.final_responses = set()
        self.seen_inputs = set()
        self.step_covered = {}
        self.last_response = None
        self.latest_planner = None
        self.tool_states = {}
        self.background = False

    def poll(self):
        if not self.database.is_file():
            return Snapshot()
        answers, tools, changes = [], [], []
        with closing(sqlite3.connect(self.database.as_uri() + '?mode=ro', uri=True, timeout=2)) as db:
            db.execute('BEGIN')
            if 'task_details' not in {r[1] for r in db.execute('PRAGMA table_info(steps)')}:
                return Snapshot()  # Older native schema has no background-task records.
            latest = db.execute('SELECT idx,step_type,status FROM steps ORDER BY idx DESC LIMIT 1').fetchone()
            if not self.background:
                self.background = bool(db.execute(
                    'SELECT 1 FROM steps WHERE idx>? AND task_details IS NOT NULL LIMIT 1',
                    (self.boundary,)).fetchone())
            marks = ','.join('?' for _ in self.waiting) or 'NULL'
            projection = '''SELECT idx,step_type,status,task_details,
                CASE WHEN step_type IN (14,15,17,101,132) THEN step_payload END,
                CASE WHEN step_type=132 THEN metadata END FROM steps'''
            rows = db.execute(projection + f' WHERE idx IN ({marks}) ORDER BY idx',
                              tuple(sorted(self.waiting))).fetchall()
            rows += db.execute(projection + ' WHERE idx>? ORDER BY idx LIMIT 128',
                               (self.cursor,)).fetchall()
            for index, kind, status, task, payload, metadata in rows:
                self.cursor = max(self.cursor, index)
                if status in (3, 4, 6, 7, 12):
                    self.waiting.discard(index)
                else:
                    self.waiting.add(index)
                if kind == 14 and payload:
                    self.seen_inputs.update(MARKER.findall(bytes(payload).decode('utf-8', 'ignore')))
                if task:
                    task_id = blob(task, 1).decode('utf-8')
                    self.tasks[task_id] = (index, status)
                    self.background = True
                    # Cancelled/interrupted tasks and early-cancelled timers
                    # do not promise a task_notification. They must not hold
                    # an otherwise completed model response open forever.
                    if status in (4, 6, 12) or (status == 3 and cancelled_schedule(payload)):
                        self.no_notification.add(task_id)
                if kind == 101 and blob(blob(payload, 114), 3) == b'task_notification':
                    notice = blob(blob(payload, 114), 1).decode('utf-8')
                    # Schedule notifications carry the task identity in the
                    # native message envelope and arbitrary reminder content.
                    # Command notifications also have this envelope; retain
                    # the old body-only format for older native records.
                    header = notice.partition(' content=')[0] if notice.startswith('[Message] ') else ''
                    match = re.search(r'\bsender=([^\s]+)', header)
                    if match is None:
                        match = re.search(r'Task id "([^"]+)" finished with result:', notice)
                    if match:
                        self.notified.add(match[1])
                        self.notification_index = max(self.notification_index, index)
                if kind == 15 and status == 3 and index not in self.responses and index not in self.tool_call_responses:
                    self.step_covered[index] = frozenset(self.seen_inputs)
                    has_following_tool = bool(
                        planner_has_tool_calls(payload)
                        or db.execute(
                            'SELECT 1 FROM steps WHERE idx>? AND step_type=132 '
                            'AND idx<COALESCE((SELECT MIN(idx) FROM steps WHERE idx>? AND step_type IN (14,15,101)), 2147483647) LIMIT 1',
                            (index, index),
                        ).fetchone()
                    )
                    if has_following_tool:
                        self.tool_call_responses.add(index)
                    text = public_response(payload)
                    self.responses.add(index)
                    if self.latest_planner is None or index > self.latest_planner[0]:
                        self.latest_planner = (index, text)
                    if text.strip():
                        has_pending_background = bool(
                            self.waiting
                            or not (self.tasks.keys() <= self.notified | self.no_notification)
                        )
                        answers.append((index, text))
                        if not has_following_tool and not has_pending_background:
                            self.final_responses.add(index)
                        if not has_following_tool and (self.last_response is None or index >= self.last_response[0]):
                            self.last_response = (index, text)
                if kind == 132 and self.tool_states.get(index) != status:
                    self.tool_states[index] = status
                    # metadata.tool_call.name only: no arguments/command lines,
                    # credentials, output or planner reasoning in progress.
                    name = blob(blob(metadata, 4), 2).decode('utf-8')
                    if name:
                        tools.append((index, name, status, metadata))
                    if status == 3:
                        change = file_edit(payload)
                        if change:
                            changes.append((index, change))
                if self.background and kind == 17 and status in (3, 6, 7, 12):
                    # ERROR_MESSAGE is also AGY's native auto-retry journal.
                    # Observe the retry without terminating the running model;
                    # use the same classifier as foreground reconciliation.
                    step = _project_error_steps([(index, status, payload)])[0]
                    if (not _native_retry_error(step)
                            and not db.execute('SELECT 1 FROM steps WHERE idx>? AND step_type=15 AND status=3 LIMIT 1', (index,)).fetchone()):
                        raise native_error(payload, index)
            has_pending_tool_dispatch = bool(
                latest
                and latest[1:] == (15, 3)
                and latest[0] in self.tool_call_responses
            )
            settled = bool(latest and self.cursor >= latest[0] and not self.waiting
                           and not has_pending_tool_dispatch
                           and self.tasks.keys() <= self.notified | self.no_notification
                           and latest[1:] == (15, 3)
                           and latest[0] in self.responses
                           and latest[0] not in self.tool_call_responses
                           and latest[0] > self.notification_index)
            pending_tasks = bool(self.waiting or has_pending_tool_dispatch
                                 or not (self.tasks.keys() <= self.notified | self.no_notification)
                                 or (latest and latest[0] <= self.notification_index))
            final_indices = frozenset(idx for idx, _ in answers if idx in self.final_responses)
            covered_map = {idx: self.step_covered.get(idx, frozenset()) for idx, _ in answers}
        return Snapshot(self.background, settled, tuple(answers), tuple(tools), tuple(changes),
                        self.last_response, pending_tasks, final_indices, covered_map,
                        terminal_response=self.latest_planner if settled else None)
