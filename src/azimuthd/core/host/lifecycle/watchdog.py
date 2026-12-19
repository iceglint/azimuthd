"""0-LLM recovery bootstrap. Deliberately uses only Python's standard library.

Install this entry outside the mutable runtime checkout. Rollback materializes
the already available good Git source temporarily, then uses its cortexctl deploy
implementation; a broken new CLI is not its own recovery dependency.
"""
import argparse
from functools import lru_cache
import fcntl
import http.client
import io
import json
import os
from pathlib import Path
import re
import socket
import ssl
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request

CORE_UNITS = (
    'cortex-router.service',
    'cortex-message.service',
    'cortex-workers.service',
)

# prepare_watchdog replaces this value with the selected Surface hook sources.
# Installed recovery never imports the mutable runtime checkout.
SURFACE_RECOVERY_SOURCES = None


@lru_cache(maxsize=1)
def surface_recovery_modules():
    sources = SURFACE_RECOVERY_SOURCES
    if sources is None:
        from azimuthd.core.edge.ports.platform_registry import lifecycle
        sources = lifecycle('watchdog_source')
    modules = []
    for source in sources:
        namespace = {'__name__': 'surface_recovery'}
        exec(compile(source, '<surface-recovery>', 'exec'), namespace)
        modules.append(namespace)
    return modules


def surface_recovery(action, *args):
    results = []
    for namespace in surface_recovery_modules():
        callback = namespace.get(action)
        if callback is not None:
            results.append(callback(*args))
    return results


UNITS = (*CORE_UNITS, *(unit for units in surface_recovery('units') for unit in units))


def standalone_source():
    from azimuthd.core.edge.ports.platform_registry import lifecycle
    source = Path(__file__).read_text()
    return source.replace('SURFACE_RECOVERY_SOURCES = None',
                          'SURFACE_RECOVERY_SOURCES = ' + repr(lifecycle('watchdog_source')), 1)

_DURATION_RE = re.compile(r'(\d+(?:\.\d+)?)\s*(usec|us|msec|ms|sec|s|min|m|hr|h|d|w)?', re.IGNORECASE)
_DURATION_FACTORS = {
    'usec': 1e-6, 'us': 1e-6,
    'msec': 1e-3, 'ms': 1e-3,
    'sec': 1.0, 's': 1.0, '': 1.0,
    'min': 60.0, 'm': 60.0,
    'hr': 3600.0, 'h': 3600.0,
    'd': 86400.0, 'w': 604800.0,
}


def _parse_systemd_seconds(raw):
    if not raw:
        return None
    text = str(raw).strip()
    if not text or text.lower() == 'infinity':
        return None
    matches = list(_DURATION_RE.finditer(text))
    if not matches:
        return None
    total = 0.0
    for m in matches:
        unit = (m.group(2) or '').lower()
        total += float(m.group(1)) * _DURATION_FACTORS[unit]
    return total


def transport_error(error):
    """Typed transient reads only; the recovery bootstrap stays stdlib-only."""
    if isinstance(error, (urllib.error.HTTPError, ssl.SSLCertVerificationError)):
        return False
    if isinstance(error, urllib.error.URLError):
        return transport_error(error.reason)
    return isinstance(error, (TimeoutError, ConnectionError, ssl.SSLEOFError,
                              http.client.IncompleteRead)) or (
        isinstance(error, socket.gaierror) and error.errno == socket.EAI_AGAIN)


HEALTH_TIMEOUT_SECONDS = 5


def host_full_stall_usec():
    """Kernel-accounted shared stalls, not load average or cumulative Swap use."""
    samples = {}
    for resource in ('io', 'memory'):
        try:
            lines = (Path('/proc/pressure') / resource).read_text().splitlines()
            fields = next(line.split()[1:] for line in lines if line.startswith('full '))
            samples[resource] = int(dict(field.split('=', 1) for field in fields)['total'])
        except (OSError, ValueError, KeyError, StopIteration):
            pass  # Missing evidence does not change ordinary recovery.
    return samples


def deadline_error(error):
    if isinstance(error, urllib.error.HTTPError):
        return error.code == 504
    if isinstance(error, urllib.error.URLError):
        return deadline_error(error.reason)
    return isinstance(error, TimeoutError)


def read_health(opener, url):
    """Confirm a transport failure with one fresh read before recovery acts.

    Both reads retain the existing 5s socket budget. The second is the minimum
    independent evidence needed to distinguish a failed observation from an
    unavailable service; no cached success, business replay or added wait loop.
    HTTP/content/semantic failures do not enter this transport confirmation.
    """
    def read():
        try:
            with opener.open(url, timeout=HEALTH_TIMEOUT_SECONDS) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            error.close()
            raise
    try:
        return read(), None
    except Exception as error:
        if not transport_error(error):
            raise
        recovered_error = type(error).__name__
    return read(), recovered_error




def send_oob_slack_alert(config, *, text, thread_ts=None):
    results = surface_recovery('out_of_band_alert', config, text, thread_ts)
    return results[0] if results else {'sent': False, 'reason': 'alert_surface_unavailable'}


def command(args, **kwargs):
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=kwargs.pop('timeout',30), **kwargs).stdout.strip()


def write_state(path, value):
    raw = json.dumps(value,separators=(',',':'))+'\n'
    if len(raw.encode()) >= 4096:
        raise ValueError('watchdog state exceeded its reviewed 4KB representation')
    fd, name = tempfile.mkstemp(prefix='.'+path.name,dir=path.parent)
    try:
        with os.fdopen(fd,'w') as stream:
            stream.write(raw);stream.flush();os.fsync(stream.fileno())
        os.replace(name,path)
    finally:
        Path(name).unlink(missing_ok=True)


class Watchdog:
    def __init__(self, config, *, probe=None, restart=None, deploy=None, report=None,
                 alert=None, compatible=None, clock=time.time, monotonic=time.monotonic):
        self.config=config
        self.root=Path(config['state_dir'])
        self.path=self.root/'last-good-generation.json'
        self.probe=probe or self.health
        self.restart=restart or self.restart_failed
        self.deploy=deploy or self.rollback
        self.report=report or self.report_incident
        self.alert=alert or self.send_alert
        self.compatible=compatible or self.generation_compatible
        self.clock=clock
        self.monotonic=monotonic

    def head(self):
        return command(['git','-C',self.config['checkout'],'rev-parse','HEAD'])

    def health(self):
        snapshots={}
        before_stall=host_full_stall_usec()
        mono_now=self.monotonic()
        fallback_transition=float(self.config.get('watchdog_transition_seconds',120))
        for unit in UNITS:
            try:
                fields=dict(line.split('=',1) for line in command(['systemctl','show',unit,
                    '--property=ActiveState,SubState,MainPID,NRestarts,Job,Result,StateChangeTimestampMonotonic,TimeoutStartUSec,TimeoutStopUSec']).splitlines() if '=' in line)
                active=fields.get('ActiveState')
                fields['healthy']=active=='active' and fields.get('SubState')=='running'
                fields['stuck']=False
                if active in ('activating','deactivating','reloading') and fields.get('Result','success')=='success':
                    raw_limit=fields.get('TimeoutStopUSec') if active=='deactivating' else fields.get('TimeoutStartUSec')
                    parsed=_parse_systemd_seconds(raw_limit)
                    budget=max((parsed+15.0) if parsed is not None else fallback_transition, 30.0)
                    changed_us=int(fields.get('StateChangeTimestampMonotonic') or 0)
                    elapsed=max(0.0, mono_now - changed_us/1_000_000.0) if changed_us>0 else 0.0
                    if changed_us>0 and elapsed>=budget:
                        fields['pending']=False
                        fields['stuck']=True
                        fields['healthy']=False
                        fields['transition_seconds']=round(elapsed,1)
                    else:
                        fields['pending']=True
                else:
                    fields['pending']=False
                snapshots[unit]=fields
            except Exception as exc:
                snapshots[unit]={'healthy':False,'pending':False,'stuck':False,'error':type(exc).__name__}
        base=self.config.get('api_base_url','http://127.0.0.1:18184')
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
        http_targets=(
            ('cortex-router.service', base+'/_router/health'),
            ('cortex-message.service', base+'/health?liveness=true'),
        )
        http_targets += tuple(entry for entries in surface_recovery('health_targets', self.config) for entry in entries)
        for unit,url in http_targets:
            try:
                health,recovered_error=read_health(opener,url)
                if recovered_error:
                    snapshots[unit]['transport_recovered']=recovered_error
                if unit=='cortex-router.service':
                    healthy=bool(health.get('ok'))
                elif unit=='cortex-message.service':
                    # Application incidents alone are not proof the Core is dead.
                    healthy=bool(health.get('background_loops')) and all(health['background_loops'].values())
                else:
                    # External NapCat WS disconnect sets status='degraded' while host loops remain healthy.
                    healthy=(not health.get('failed_loops')
                             and (health.get('ok') is True or health.get('status') in ('ok','degraded')))
                snapshots[unit]['healthy'] &= bool(healthy) and str(health.get('pid'))==snapshots[unit].get('MainPID')
            except Exception as exc:
                row=snapshots[unit]
                row.update(healthy=False,error=type(exc).__name__)
                if deadline_error(exc):
                    row['observation_expired']=True
        now=self.clock()
        heartbeat_budget=self.config.get('watchdog_heartbeat_seconds',60)
        def heartbeat(row, name, functional):
            try:
                health=json.loads((self.root/name).read_text())
                stamp=health.get('heartbeat') or health.get('at') or health.get('updated_at') or 0
                fresh=0<=now-stamp < heartbeat_budget
                row['healthy'] &= fresh and functional(health) and str(health.get('pid'))==row.get('MainPID')
                if not fresh:
                    row.update(observation_expired=True,error='heartbeat_stale')
            except (OSError,ValueError,TypeError) as exc:
                row.update(healthy=False,observation_expired=True,error=type(exc).__name__)

        heartbeat(snapshots['cortex-workers.service'],'workers-health.json',
                  lambda h:h.get('running') is True)
        for probes in surface_recovery('watchdog_health', self.config):
            for unit, filename, functional in probes:
                if unit in snapshots:
                    heartbeat(snapshots[unit], filename, functional)
        expired=[row for row in snapshots.values() if row.get('observation_expired')
                 and row.get('ActiveState')=='active' and row.get('SubState')=='running'
                 and int(row.get('MainPID') or 0)>0 and not row.get('Job')]
        if expired:
            # A full probe budget spent in shared stalls within this very round
            # invalidates a timeout as evidence against a running process.
            # Do not sum overlapping memory and I/O stalls.
            stall = max((end-before_stall[key] for key,end in host_full_stall_usec().items()
                         if key in before_stall), default=0)
            if stall >= HEALTH_TIMEOUT_SECONDS * 1_000_000:
                for row in expired:
                    row['shared_stall_usec']=stall
        return snapshots

    def restart_failed(self, snapshots):
        # Only units verified unavailable, never healthy dependencies or Supervisor.
        for unit,state in snapshots.items():
            if not state['healthy']:
                if state.get('stuck') and state.get('ActiveState')=='deactivating':
                    try:
                        command(['sudo','-n','systemctl','kill','--kill-who=all','--signal=SIGKILL',unit])
                    except subprocess.SubprocessError:
                        pass
                job_mode='--job-mode=replace' if (state.get('stuck') or state.get('Job')) else '--job-mode=fail'
                command(['sudo','-n','systemctl','restart','--no-block',job_mode,unit])

    def generation_compatible(self, commit):
        """Only promotion uses current Core; broken code cannot erase last-good.

        Reuse the deployer's dependency graph instead of inventing a second list
        of source dependencies in this independent recovery program.
        """
        env=dict(os.environ,PYTHONPATH=str(Path(self.config['checkout'])/'src'),PYTHONDONTWRITEBYTECODE='1')
        source = Path(self.config['checkout']) / 'src'
        admin = next((name for name in ('azimuthd.core.host.lifecycle.admin',
                                       'azimuthd.core.runtime.admin', 'azimuthd.core.companion.admin')
                      if (source.joinpath(*name.split('.')).with_suffix('.py')).is_file()), None)
        if admin is None:
            return False
        try:
            result=command([self.config.get('python') or sys.executable,'-m',admin,
                'verify-core','--config',self.config['_config_path'],'--commit',commit],env=env)
            return json.loads(result)['ok'] is True
        except (OSError,ValueError,subprocess.SubprocessError):
            return False

    def rollback(self, commit, expected):
        with tempfile.TemporaryDirectory(prefix='cortex-good-bootstrap-',dir=self.root) as directory:
            raw=subprocess.run(['git','-C',self.config['checkout'],'archive',commit,'src'],
                check=True,capture_output=True,timeout=30).stdout
            with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
                archive.extractall(directory,filter='data')
            env=dict(os.environ,PYTHONPATH=str(Path(directory)/'src'),PYTHONDONTWRITEBYTECODE='1')
            command([self.config.get('python') or sys.executable,'-m','azimuthd.core.host.lifecycle.cli','deploy',
                '--config',self.config['_config_path'],'--ref',commit,'--expected-base',expected],env=env,timeout=None)

    def report_incident(self, event, *, check_kind='runtime_rollback', failure_code='runtime_generation_failed'):
        report={'service':'cortex','collector':'cortex-watchdog','check_kind':check_kind,
            'failure_code':failure_code,'snapshot':event,'evidence_path':str(self.path)}
        # The installed bootstrap must still work if importing Cortex fails.
        cli = self.config.get('incident_cli') or os.environ.get(
            'AZIMUTH_INCIDENT_CLI', os.environ.get('CORTEX_INCIDENT_CLI'))
        if not cli:
            try:
                host = json.loads((Path(self.config['_config_path']).parent / 'deployment-defaults.json').read_text())
            except (OSError, KeyError, ValueError):
                host = {}
            cli = host.get('CORTEX_INCIDENT_CLI', 'infractl')
        subprocess.run([cli,'report','--file','-'],
            input=json.dumps(report),text=True,check=True,capture_output=True,timeout=20)

    def send_alert(self, event):
        kind=event.get('kind','unhealthy')
        commit_short=str(event.get('git_commit') or '')[:12]
        elapsed=event.get('elapsed_seconds',0)
        if kind=='recovered':
            text=(f"[cortex-watchdog 通道外恢复通知] Cortex 巡检单元已全部恢复正常"
                  f"（持续 {elapsed}s, commit: `{commit_short}`）")
        else:
            try:
                self.report_incident(
                    event,
                    check_kind='sustained_unhealthy',
                    failure_code=str(event.get('state') or 'sustained_unhealthy'),
                )
            except Exception:
                pass
            lines=[
                f"[cortex-watchdog 通道外直连告警] Cortex 持续异常 {elapsed}s"
                f"（状态: `{event.get('state')}`, commit: `{commit_short}`）"
            ]
            for unit, detail in sorted((event.get('unhealthy_units') or {}).items()):
                parts=[f"{k}={v}" for k,v in detail.items() if v]
                lines.append(f"- `{unit}`: {', '.join(parts) if parts else 'unhealthy'}")
            text='\n'.join(lines)
        return send_oob_slack_alert(self.config, text=text, thread_ts=event.get('thread_ts'))

    def recover(self, good, bad):
        # CLI serializes the switch and checks the observed bad generation again.
        if self.head()!=bad:
            return {'state':'deployment_advanced','observed_bad_commit':bad}
        try:self.deploy(good,bad)
        except Exception as exc:
            # The deploy command captures stderr. Preserve the actual failed
            # stage in the incident instead of only "exit status 1".
            detail=str(exc)
            if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
                lines=exc.stderr.strip().splitlines()
                if lines:
                    detail += ': ' + lines[-1][:1024]
            state=json.loads(self.path.read_text())
            state.setdefault('failure',{}).update(rollback_attempted=True,rollback_error=type(exc).__name__)
            write_state(self.path,state)
            self.report({'bad_commit':bad,'last_good_commit':good,'at':self.clock(),
                         'recovered':False,'rollback_error':detail})
            return {'state':'rollback_failed','bad_commit':bad,'error':detail}
        after=self.probe()
        event={'bad_commit':bad,'last_good_commit':good,'at':self.clock(),
               'recovered':self.head()==good and all(row['healthy'] for row in after.values())}
        state=json.loads(self.path.read_text())
        state['last_rollback']=event
        state.pop('failure',None)
        write_state(self.path,state)
        self.report(event)
        state['last_rollback']['reported']=True
        write_state(self.path,state)
        return {'state':'rolled_back',**event}

    def _sustain_unhealthy(self, state, snapshot, *, head, good, now, terminal_state,
                           evidence_key='failure', notify=True):
        failure=state[evidence_key]
        changed=False
        extra={}
        retry_every=self.config.get('watchdog_retry_restart_seconds',300)
        last_restart=failure.get('last_restart_at',failure.get('at',now))
        if evidence_key=='failure' and retry_every>0 and now-last_restart>=retry_every:
            failure['last_restart_at']=now
            changed=True
            extra['restart_retried']=True
            try:
                self.restart(snapshot)
                failure.pop('restart_error',None)
            except Exception as exc:
                failure['restart_error']=type(exc).__name__
        alert_after=self.config.get('watchdog_alert_after_seconds',180)
        cooldown=self.config.get('watchdog_alert_cooldown_seconds',3600)
        last_alert=failure.get('alert_at')
        if notify and now-failure.get('at',now)>=alert_after and (last_alert is None or now-last_alert>=cooldown):
            unhealthy={
                u:{
                    'active':r.get('ActiveState'),
                    'sub':r.get('SubState'),
                    'job':r.get('Job') or None,
                    'stuck':True if r.get('stuck') else None,
                    'error':r.get('error'),
                    'shared_stall_usec':r.get('shared_stall_usec'),
                }
                for u,r in snapshot.items() if not r.get('healthy')
            }
            try:
                res=self.alert({
                    'kind':'unhealthy',
                    'state':terminal_state,
                    'git_commit':head,
                    'last_good_commit':good,
                    'since':failure.get('at',now),
                    'elapsed_seconds':round(now-failure.get('at',now),1),
                    'unhealthy_units':unhealthy,
                    'thread_ts':failure.get('alert_ts'),
                })
            except Exception:
                res=None
            if isinstance(res,dict) and res.get('sent'):
                failure['alert_at']=now
                if res.get('ts') and not failure.get('alert_ts'):
                    failure['alert_ts']=res['ts']
                changed=True
                extra['alert_sent']=True
        if changed:
            write_state(self.path,state)
        result={'state':terminal_state,'git_commit':head,**extra}
        if terminal_state=='rollback_failed':
            result['last_good_commit']=good
        return result

    def tick(self, *, defer_deploy=False):
        now=self.clock();head=self.head()
        try:state=json.loads(self.path.read_text()) if self.path.exists() else {}
        except (OSError,ValueError):state={}
        snapshot=self.probe()
        stable=all(row['healthy'] for row in snapshot.values())
        signature={unit:{k:row.get(k) for k in ('MainPID','NRestarts')} for unit,row in snapshot.items()}
        good=state.get('git_commit')
        deferred={u:r['shared_stall_usec'] for u,r in snapshot.items() if r.get('shared_stall_usec')}
        if stable:
            observation=state.pop('observation',None)
            failure=state.pop('failure',None)
            prior_failure=next((row for row in (failure,observation)
                                if row and row.get('alert_at') is not None), None)
            if prior_failure and prior_failure.get('alert_at') is not None:
                try:
                    self.alert({
                        'kind':'recovered',
                        'git_commit':head,
                        'since':prior_failure.get('at',now),
                        'elapsed_seconds':round(now-prior_failure.get('at',now),1),
                        'thread_ts':prior_failure.get('alert_ts'),
                    })
                except Exception:
                    pass
            event=state.get('last_rollback')
            if event and not event.get('reported'):
                self.report(event)
                event['reported']=True
            if not self.compatible(head):
                state.pop('candidate',None)
                write_state(self.path,state)
                return {'state':'healthy_generation_unverified','last_good_commit':state.get('git_commit')}
            candidate=state.get('candidate',{})
            if candidate.get('git_commit')!=head or candidate.get('units')!=signature:
                state['candidate']={'git_commit':head,'since':now,'units':signature}
            elif now-candidate['since']>=self.config.get('watchdog_observation_seconds',180):
                state.update(git_commit=head,promoted_at=now,units=signature)
            write_state(self.path,state)
            return {'state':'healthy','last_good_commit':state.get('git_commit'),'candidate':head}
        state.pop('candidate',None)
        if any(row.get('pending') for row in snapshot.values()):
            write_state(self.path,state)
            return {'state':'lifecycle_pending','git_commit':head}
        # Initial recovery gets one immediate restart attempt, then bounded retry/alert.
        failure=state.get('failure')
        recovery_snapshot={u:r for u,r in snapshot.items() if u not in deferred}
        if deferred:
            observed=state.get('observation',{})
            if observed.get('git_commit')!=head:
                state['observation']={'git_commit':head,'at':now}
            # There can be an independent, definite service failure in this
            # round. Recover only that unit; no whole-generation rollback while
            # a shared stall has made some of the health evidence inconclusive.
            if any(not r['healthy'] for r in recovery_snapshot.values()):
                if not failure or failure.get('git_commit')!=head:
                    state['failure']={'git_commit':head,'at':now,'restart_attempted':True,'last_restart_at':now}
                    write_state(self.path,state)
                    try:self.restart(recovery_snapshot)
                    except Exception as exc:state['failure']['restart_error']=type(exc).__name__
                else:
                    self._sustain_unhealthy(state,recovery_snapshot,head=head,good=good,now=now,
                                             terminal_state='unhealthy_during_host_stall',notify=False)
            write_state(self.path,state)
            result=self._sustain_unhealthy(state,snapshot,head=head,good=good,now=now,
                                            terminal_state='probe_deferred_host_stall',
                                            evidence_key='observation')
            return {**result,'deferred_units_usec':deferred}
        observation=state.pop('observation',None)
        if not failure or failure.get('git_commit')!=head:
            state['failure']={'git_commit':head,'at':now,'restart_attempted':True,'last_restart_at':now}
            if observation and observation.get('git_commit')==head and observation.get('alert_at') is not None:
                state['failure'].update({k:observation[k] for k in ('alert_at','alert_ts') if k in observation})
            write_state(self.path,state)
            try:self.restart(snapshot)
            except Exception as exc:state['failure']['restart_error']=type(exc).__name__
            write_state(self.path,state)
            return {'state':'restart_attempted','git_commit':head}
        if good and head!=good:
            if failure.get('rollback_attempted'):
                return self._sustain_unhealthy(state,snapshot,head=head,good=good,now=now,terminal_state='rollback_failed')
            if defer_deploy:return {'state':'rollback_required','last_good_commit':good,'bad_commit':head}
            return self.recover(good,head)
        return self._sustain_unhealthy(state,snapshot,head=head,good=good,now=now,terminal_state='unhealthy_no_older_good_generation')


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',required=True,type=Path)
    parser.add_argument('--status',action='store_true',help='Read-only health/state; no restart, promotion or deployment')
    args=parser.parse_args(argv)
    cfg=json.loads(args.config.read_text());cfg['_config_path']=str(args.config)
    watchdog=Watchdog(cfg)
    if args.status:
        state=json.loads(watchdog.path.read_text()) if watchdog.path.exists() else {}
        print(json.dumps({'head':watchdog.head(),'units':watchdog.health(),'last_good':state}));return
    # Hold the lock across observation/promotion/restart. A rollback releases it
    # and uses the normal serialized deployer with an expected-base check.
    with (Path(cfg['state_dir'])/'deploy.lock').open('a+') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            print(json.dumps({'state':'deployment_in_progress'}));return
        result=watchdog.tick(defer_deploy=True)
    if result['state']=='rollback_required':
        result=watchdog.recover(result['last_good_commit'],result['bad_commit'])
    print(json.dumps(result))


if __name__=='__main__':main()
