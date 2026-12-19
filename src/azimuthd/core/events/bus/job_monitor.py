"""Waitpoint observer identity and bounded lost-publisher reconciliation."""
import json
from pathlib import Path
import re
import subprocess
import time


def validate(instance):
    if isinstance(instance, dict):
        if set(instance) == {"pid", "start_time_ticks"} and all(
            type(n) is int and n > 0 for n in instance.values()
        ):
            return
        if (
            set(instance) == {"systemd_unit", "invocation_id"}
            and re.fullmatch(r"[a-zA-Z0-9_@.:-]+\.service", str(instance["systemd_unit"]))
            and re.fullmatch("[0-9a-f]{32}", str(instance["invocation_id"]))
        ):
            return
    raise ValueError("invalid_monitor_instance")


def proc(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return fields[0], int(fields[19])


def exited(instance):
    validate(instance)
    if "pid" in instance:
        try:
            state, start = proc(instance["pid"])
            return state in ("Z", "X") or start != instance["start_time_ticks"]
        except FileNotFoundError:
            return True
        except (OSError, IndexError, ValueError):
            return False
    try:
        info = subprocess.run(
            [
                "systemctl",
                "--user",
                "show",
                "-p",
                "InvocationID",
                "-p",
                "ActiveState",
                "--",
                instance["systemd_unit"],
            ],
            capture_output=True,
            text=True,
            timeout=3,
            check=True,
        )
        values = dict(line.split("=", 1) for line in info.stdout.splitlines() if "=" in line)
        invocation = values.get("InvocationID")
        return values.get("ActiveState") in ("inactive", "failed") or bool(
            invocation and invocation != instance["invocation_id"]
        )
    except (OSError, subprocess.SubprocessError):
        return False


OUTCOME_LIMIT = 8192


class OutcomeUnreadable(Exception):
    """A receipt has not been conclusively ruled out."""


def receipt_directory(workspace):
    root = Path(workspace, 'data-workspace').resolve(strict=True)
    spool = root / '.azimuth-local-jobs'
    spool.mkdir(mode=0o700, exist_ok=True)
    if spool.is_symlink() or not spool.is_dir():
        raise ValueError('invalid_local_job_receipt_directory')
    return spool


class ExitProbePolicy:
    def __init__(self, pending=lambda p: False):
        self.pending = pending

    def confirmed(self, point):
        return exited(json.loads(point["monitor_instance_json"])) and not self.pending(point)


def reconcile(store, policy=None):
    from azimuthd.core.events.bus.points import resolve

    policy = policy or getattr(store, "exit_probe_policy", None) or ExitProbePolicy()
    for p in store.db.execute(
        """SELECT * FROM event_waitpoints WHERE state='open' AND kind='job' AND monitor_instance_json IS NOT NULL
            AND (expires_at IS NULL OR expires_at>?)""",
        (time.time(),),
    ).fetchall():
        if not policy.confirmed(p):
            continue
        with store.tx():
            if not store.db.execute(
                "SELECT 1 FROM event_waitpoints WHERE waitpoint_id=? AND state='open'", (p["waitpoint_id"],)
            ).fetchone() or policy.pending(p):
                continue
            try:
                if body := local_outcome(store, p):
                    resolve(store, p["waitpoint_id"], **body, recovered=True)
                    continue
                resolve(
                    store,
                    p["waitpoint_id"],
                    event_id="observer-exit",
                    type="job.publisher_lost",
                    subject=p["subject"],
                    payload=dict(summary="Local observer exited; workload outcome unknown", exit_code=None),
                    monitor_instance=json.loads(p["monitor_instance_json"]),
                    lost=True,
                )
            except (KeyError, OutcomeUnreadable):
                continue


def register_local(store, owner, turn_id, data, *, task_authority_id=None, grant=None):
    """Bind a launch performed by the task, never execute an argv on Core."""
    from azimuthd.core.events.bus.points import create, digest
    from azimuthd.core.events.bus.routing import publish
    from azimuthd.core.events.ownership import allows, current_grant
    from azimuthd.core.storage.task_authority import turn

    task = turn(store.db, owner.session_id, turn_id)
    grant = grant if grant is not None else current_grant(store, owner, turn_id=turn_id)
    if (not task or not allows(grant, 'jobs.register', owner)
            or (task_authority_id is not None and task.task_id != task_authority_id)):
        raise PermissionError
    if (set(data) - {'request_key', 'monitor_instance', 'callback_hash', 'invocation_id', 'command_digest', 'cancel_scope'}
            or not {'request_key','monitor_instance','callback_hash','invocation_id','command_digest'} <= data.keys()
            or data.get('cancel_scope') not in (None, 'managed', 'detach')):
        raise ValueError('invalid_job_registration')
    key, callback_hash, inv, command = (data[k] for k in
                                        ('request_key', 'callback_hash', 'invocation_id', 'command_digest'))
    if (not isinstance(key, str) or not key.strip() or len(key) > 200
            or not all(isinstance(v, str) and re.fullmatch(p, v) for p, v in
                       (('[a-f0-9]{64}', callback_hash), ('[a-f0-9]{64}', command), ('[a-f0-9]{32}', inv)))):
        raise ValueError('invalid_job_registration')
    instance = data['monitor_instance']
    validate(instance)
    with store.tx():
        run = store.db.execute('SELECT run_id FROM turns WHERE turn_id=? AND session_id=?',
                               (turn_id, owner.session_id)).fetchone()
        if not run or not run[0]:
            raise PermissionError
        identity = digest(json.dumps([owner.session_id, run[0], key]))
        old = store.db.execute("SELECT payload FROM events WHERE source='cortex.local-job' AND event_id=?",
                               (identity,)).fetchone()
        if old and old[0]:
            payload = json.loads(old[0])
            if (payload['command_digest'] != command or payload.get('cancel_scope') != data.get('cancel_scope')
                    or payload.get('_task_authority_id') != task.task_id):
                raise ValueError('request_key_conflict')
            return {**payload['receipt'], 'launch': payload['invocation_id'] == inv
                    and payload['callback_hash'] == callback_hash and payload['instance'] == instance,
                    'replayed': True, 'workspace': owner.workspace}
        if old:
            raise ValueError('request_key_conflict')
        if 'pid' in instance:
            try:
                if proc(instance['pid'])[1] != instance['start_time_ticks']:
                    raise ValueError('local_job_instance_not_live')
            except (OSError, ValueError, IndexError) as exc:
                raise ValueError('local_job_instance_not_live') from exc
        if exited(instance):
            raise ValueError('local_job_instance_not_live')
        try:
            receipt_directory(owner.workspace)
        except OSError as exc:
            raise ValueError('local_job_receipt_directory_unavailable') from exc
        point = create(store, owner, kind='job', subject='local-job:' + identity,
                       monitor_instance=instance, callback_hash=callback_hash, task_authority_id=task.task_id,
                       grant=grant)
        receipt = {'waitpoint_id': point['waitpoint_id'], 'subject': 'local-job:' + identity,
                   'source': 'waitpoint:' + point['waitpoint_id'], 'run_id': run[0], 'invocation_id': inv}
        publish(store, source='cortex.local-job', event_id=identity, type='job.registration',
                subject=receipt['subject'], owner_sid=owner.session_id, run_id=run[0],
                waitpoint_id=point['waitpoint_id'], terminal=True,
                payload={'receipt': receipt, 'invocation_id': inv, 'callback_hash': callback_hash,
                         'instance': instance, 'command_digest': command, 'cancel_scope': data.get('cancel_scope'),
                         '_task_authority_id': task.task_id})
        return {**receipt, 'launch': True, 'replayed': False, 'workspace': owner.workspace}


def local_outcome(store, point):
    """Recover only the fixed, per-instance receipt, never a caller-provided path."""
    import os
    import stat

    row = store.db.execute("""SELECT payload FROM events WHERE source='cortex.local-job'
                  AND waitpoint_id=? AND type='job.registration'""", (point['waitpoint_id'],)).fetchone()
    if not row:
        return None
    if not row[0]:
        raise OutcomeUnreadable
    from azimuthd.core.events.bus.subscriptions import current_session
    try:
        data = json.loads(row[0])
        workspace = current_session(store, point['owner_session_id']).workspace
        # The workspace's data-workspace may itself be an operator-managed link.
        root = Path(workspace, 'data-workspace').resolve(strict=True)
        dfd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            jobs = os.open('.azimuth-local-jobs', os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dfd)
            try:
                try:
                    fd = os.open(data['invocation_id'] + '.json', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=jobs)
                except FileNotFoundError:
                    return None
                with os.fdopen(fd, 'rb') as stream:
                    if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                        raise OutcomeUnreadable
                    raw = stream.read(OUTCOME_LIMIT + 1)
            finally:
                os.close(jobs)
        finally:
            os.close(dfd)
        if len(raw) > OUTCOME_LIMIT:
            raise OutcomeUnreadable
        body = json.loads(raw)
        if (not isinstance(body, dict) or body.get('subject') != point['subject']
                or body.get('monitor_instance') != data['instance'] or body.get('event_id') != 'exit'
                or body.get('type') not in ('job.completed', 'job.failed', 'job.cancelled')
                or not isinstance(body.get('payload'), dict)
                or type(body['payload'].get('exit_code')) is not int
                or set(body) != {'subject','monitor_instance','event_id','type','payload'}):
            raise OutcomeUnreadable
        return body
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise OutcomeUnreadable from exc
