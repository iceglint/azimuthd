"""Catalog change -> Cortex C2C job -> validated atomic model order.

The timer invokes observe with the actual CLI catalog. It never runs an LLM poll.
The task-specific ranking instruction is an audit/job body, not a base prompt.
"""
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import sys
import time
from urllib.parse import urlencode
from urllib.error import HTTPError, URLError

from azimuthd.core.edge.ports import paths
from azimuthd.core.edge.http.service_client import ServiceClient
from azimuthd.surfaces.slack.product.models.model_failover import DEFAULT_POLICY, atomic_write, validate_policy

DEFAULT_SOURCE = 'model-catalog-watch'
CATALOG_DELEGATE = f'automation:{DEFAULT_SOURCE}'
REQUEST_TIMEOUT = 4
RETRYABLE_CONSUMPTION = {'failed', 'interrupted'}


@contextmanager
def policy_lock(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def catalog_metadata(models):
    result = {}
    for m in models:
        slug = m['slug']
        levels = m.get('supported_reasoning_levels', [])
        efforts = [x.get('effort', x.get('reasoningEffort')) if isinstance(x, dict) else x for x in levels]
        if not efforts:
            raise ValueError('catalog lacks reasoning capabilities: ' + slug)
        result[slug] = {'description': m.get('description', ''), 'efforts': efforts,
            'supported_reasoning_levels': levels,
            'default_effort': m.get('default_reasoning_level'),
            'context_window': m.get('context_window'), 'input_modalities': m.get('input_modalities', [])}
    if not result:
        raise ValueError('empty catalog is not a model removal event')
    return result


def revision(models):
    # Digest here is a content identity for idempotent delivery/CAS, not Git versioning.
    # Keep the existing identity of routing capabilities; help text alone
    # should not invalidate a pending job or request another ranking.
    capabilities = {model: {k: v for k, v in metadata.items() if k != 'supported_reasoning_levels'}
                    for model, metadata in models.items()}
    return hashlib.sha256(json.dumps(capabilities, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:24]


def ranking_body(policy, path):
    # Use the canonical, versioned executable even during migration of the
    # old spelling. Unlike policy.management_source, it is not data-selected.
    script = Path(__file__).resolve().parents[6] / 'bin' / 'cortex-model-order'
    entry = [sys.executable, str(script)] if script.is_file() else [sys.executable, '-m', 'azimuthd.surfaces.slack.product.models.model_order']
    source = policy.get('source') or paths.setting('CORTEX_MODEL_ORDER_SOURCE', DEFAULT_SOURCE)
    # Pin the observed catalog: stale agents cannot overwrite a more recent one.
    return ('系统任务：Codex 模型目录已变化。来源为控制面目录监听，不是 Owner 新发言。'
        '既有排序来源：'+source+'（仅作背景，不授予写权限）。'
        '本次只涉及本机 Slack/QQ 共用降级顺序，不改变默认模型、服务代码或发布版本。\n'
        '根据随单目录和旧顺序，比较现有官方描述及可验证资料，'
        '按通用开发/研究能力排序（不是 UI priority 或价格顺序），说明未验证的相邻位置判断。'
        '保留已核实的既有相对顺序，除非当前目录已有明确的新依据。'
        '请在本线程交付完整候选顺序、依据与限制。只有具备共用降级顺序写权限时才执行以下 CLI；'
        '否则明确标记为待 Owner 应用的候选，不要把建议当作生效结果。\n'
        +shlex.join((*entry, 'set-order', '--policy', str(path), '--expected-revision'))+' '
        +policy['catalog_revision']+' --order MODEL1 MODEL2 ... --reason "排序依据"\n'
        '目录更新冲突时重新读取最新目录，不覆盖较新的观察。失败时保留旧可用顺序并准确报告。\n'
        '观测目录：'+json.dumps(policy['models'], ensure_ascii=False)+'\n旧顺序：'+json.dumps(policy['order']))


def ranking_receipt(client, delivery_id):
    return client.request('GET', '/v1/status/' + delivery_id, timeout=REQUEST_TIMEOUT)


def ranking_lookup(client, request_key):
    return client.request('GET', '/v1/service/deliveries?' + urlencode({'request_key': request_key}),
                          timeout=REQUEST_TIMEOUT)['delivery']


def ranking_key(policy, attempt):
    return f'codex-catalog-rank:{policy["catalog_revision"]}:{attempt}'


def submit_ranking(policy, path, *, client=None):
    client = client or ServiceClient(DEFAULT_SOURCE, config_path=paths.resolve_cortex_config_path())
    attempt = policy.get('ranking_attempt', 0)
    prior = policy.get('ranking_delivery_id')
    request_key = ranking_key(policy, attempt)
    try:
        return _submit_ranking(policy, path, client, attempt, prior, request_key)
    except (TimeoutError, URLError, RuntimeError) as exc:
        # A socket or gateway timeout does not tell us whether Core committed
        # the request. Keep the same operation for the next observation.
        if not (isinstance(exc, TimeoutError)
                or isinstance(exc, URLError) and isinstance(exc.reason, TimeoutError)
                or isinstance(exc.__cause__, HTTPError) and exc.__cause__.code == 504):
            raise
        return {'state': 'receipt_pending'}


def _submit_ranking(policy, path, client, attempt, prior, request_key):
    now = time.time()
    target = None  # Core uses this principal's configured Slack channel.
    kwargs = {'destination': 'new_thread', 'title': 'Codex 模型目录变更 · 自动排位'}
    if prior:
        receipt = ranking_receipt(client, prior)
        if receipt['state'] == 'delivery_failed':
            # Preserve the original ID and receipts; do not open another
            # thread when delivery may have reached Slack.
            raise RuntimeError(f'Cortex ranking delivery failed: {prior}')
        consumption = (receipt.get('target_consumption') or {}).get('state')
        if receipt['state'] == 'delivered' and consumption == 'completed':
            # Old watchers opened another attempt even after successful Inbox
            # consumption. Recover its receipt if its POST outlived the old
            # watcher, but never post another attempt for a completed turn.
            if 'ranking_request_key' not in policy:
                next_key = ranking_key(policy, attempt + 1)
                found = ranking_lookup(client, next_key)
                if found:
                    return record_ranking(policy, found, next_key, attempt + 1, now)
            return {'delivery_id': prior, 'state': 'awaiting_order', 'consumption': consumption}
        if receipt['state'] != 'delivered' or consumption not in RETRYABLE_CONSUMPTION:
            return {'delivery_id': prior, 'state': receipt['state'], 'consumption': consumption}
        if now < policy.get('ranking_retry_at', 0):
            return {'delivery_id': prior, 'state': 'waiting_to_retry', 'consumption': consumption}
        target = receipt['target']
        if not target.get('thread'):
            raise RuntimeError(f'Cortex ranking receipt lacks a confirmed thread: {prior}')
        attempt += 1
        request_key = ranking_key(policy, attempt)
        kwargs = {'destination': 'existing'}

    # Discover a previous admission after a lost POST response or process exit
    # before the policy write. Never create a new operation key for that case.
    found = ranking_lookup(client, request_key)
    receipt = found or client.send(request_key=request_key, target=target, mode='c2c',
                                   parts=[{'kind': 'text', 'text': ranking_body(policy, path)}],
                                   timeout=REQUEST_TIMEOUT, **kwargs)
    return record_ranking(policy, receipt, request_key, attempt, now)


def record_ranking(policy, receipt, request_key, attempt, now):
    if receipt['state'] == 'delivery_failed':
        raise RuntimeError(f'Cortex ranking delivery failed: {receipt["delivery_id"]}')
    ident = receipt['delivery_id']
    policy.update(ranking_delivery_id=ident, ranking_attempt=attempt, ranking_request_key=request_key,
                  ranking_retry_at=now + min(21600, 900 * 2 ** min(attempt, 5)))
    return {'delivery_id': ident, 'state': receipt['state']}


def observe(models, path=DEFAULT_POLICY, *, submitter=submit_ranking, bootstrap=False):
    path = Path(path)
    metadata = catalog_metadata(models)
    rev = revision(metadata)
    with policy_lock(path):
        previous = json.loads(path.read_text()) if path.exists() else None
        if previous and previous.get('catalog_revision') == rev:
            policy = {**previous, 'models': metadata}
        else:
            old_order = previous['order'] if previous else list(metadata)
            retired = dict((previous or {}).get('retired_successors', {}))
            for model in metadata:
                retired.pop(model, None)
            for index, model in enumerate(old_order):
                if model not in metadata:
                    retired[model] = old_order[index + 1:]
            surviving = [m for m in old_order if m in metadata]
            # Unranked new models are not guessed into the emergency chain; the
            # existing valid chain keeps working while the durable job ranks them.
            if not surviving:
                surviving = list(metadata)
            policy = {**(previous or {}), 'enabled': True, 'order': surviving,
                'previous_order': old_order, 'models': metadata,
                'retired_successors': retired,
                'catalog_revision': rev, 'observed_at': time.time(),
                'source': (previous or {}).get('source') or paths.setting('CORTEX_MODEL_ORDER_SOURCE', DEFAULT_SOURCE),
                'ranking_pending': not bootstrap}
            for key in ('ranking_delivery_id', 'ranking_attempt', 'ranking_retry_at', 'ranking_request_key'):
                policy.pop(key, None)
        # The retired adapter's queue is no longer a source of truth. Keep
        # catalog identity and pending work, not the old transport's receipt.
        if 'ranking_request' in policy and 'ranking_delivery_id' not in policy:
            policy.pop('ranking_attempt', None)
            policy.pop('ranking_retry_at', None)
        policy.pop('ranking_request', None)
        policy.pop('management_source', None)
        if policy != previous:
            validate_policy(policy)
            atomic_write(path, policy)
        if bootstrap:
            return {'state': 'bootstrap', 'catalog_revision': rev}
        if not policy.get('ranking_pending'):
            return {'state': 'unchanged', 'catalog_revision': rev}
        before_submit = policy.copy()
        result = submitter(policy, path)
        # The durable C2C outbox retries delivery. Keep pending until set-order
        # succeeds, so an unchanged timer run can inspect/report a failed job.
        if policy != before_submit:
            atomic_write(path, policy)
        return {'state': 'ranking_pending', 'delivery': result, 'catalog_revision': rev}


def set_order(order, expected, reason, path=DEFAULT_POLICY):
    path = Path(path)
    if not reason.strip():
        raise ValueError('ranking rationale required')
    with policy_lock(path):
        policy = json.loads(path.read_text())
        if policy['catalog_revision'] != expected:
            raise ValueError('catalog changed; reread before ranking')
        if len(order) != len(set(order)) or set(order) != set(policy['models']):
            raise ValueError('order must contain every current model exactly once')
        policy.update(order=order, ranking_pending=False, ranked_at=time.time(), reason=reason)
        validate_policy(policy)
        atomic_write(path, policy)
        return {'state': 'updated', 'catalog_revision': expected, 'order': order}


def observe_active(models, path=DEFAULT_POLICY, *, submitter=submit_ranking):
    """Preserve optional activation and the failover incident intake hook."""
    path = Path(path)
    if not path.is_file():
        return {'state': 'not_activated'}
    policy = json.loads(path.read_text())
    command = policy.get('incident_command') if policy.get('enabled') else None
    if command:
        try:
            subprocess.run([*command, '--policy', str(path)], timeout=10,
                           check=True, stdout=subprocess.DEVNULL,
                           stderr=subprocess.PIPE, text=True)
        except (OSError, subprocess.SubprocessError) as exc:
            print('incident intake pending: ' + str(exc), file=sys.stderr)
    return observe(models, path, submitter=submitter)


def enroll(config_path, channel, *, apply=False, prepare_only=False):
    """Register only the catalog producer; reuse the existing config/key guards."""
    from azimuthd.tools.process.atomic_config import write_json
    from azimuthd.tools.process.config_guard import check_file, config_lock, require_service_user
    from azimuthd.core.events.bus.registration import ensure_credential
    from azimuthd.core.authority.identity.service_auth import service_table

    config_path = config_path.resolve()
    directory = config_path.parent / 'companion-credentials'
    token = directory / f'{DEFAULT_SOURCE}.token'
    target = {'platform': 'slack', 'channel': channel}
    spec = {'credential_file': str(token), 'default_target': target, 'delegate': CATALOG_DELEGATE}
    field = f'slack:{channel}'
    subject = {'allowed_actions': ['c2c_send', 'service.receipts', 'status'],
               'target_fields': [field], 'management_fields': [],
               'send_limits': [{'field': field, 'mode': 'c2c', 'address': address}
                               for address in ('new_thread', 'thread')]}

    def configure():
        config = json.loads(config_path.read_text())
        services = service_table(config, mutable=True)
        old = services.get(DEFAULT_SOURCE)
        subjects = config.setdefault('authority_policy', {}).setdefault('subjects', {})
        if old is not None:
            if old.get('default_target') != target:
                raise ValueError('refusing to replace an existing catalog service registration')
            if not old.get('delegate'):
                raise ValueError('existing catalog registration needs an explicit delegation migration')
            effective = old
        else:
            if CATALOG_DELEGATE in subjects and subjects[CATALOG_DELEGATE] != subject:
                raise ValueError('refusing to replace an existing catalog delegate')
            effective = spec
        if apply:
            uid = require_service_user(config_path.parent)
            check_file(config_path, uid)
            if (not prepare_only and effective.get('credential_file') == str(token)
                    and not effective.get('credential') and effective.get('enabled', True) is True):
                directory.mkdir(mode=0o700, exist_ok=True)
                require_service_user(directory)
                ensure_credential(token, uid)
            if old is None:
                subjects[CATALOG_DELEGATE] = subject
                services[DEFAULT_SOURCE] = effective
                write_json(config_path, config)
        return {key: effective[key] for key in ('credential_file', 'default_target', 'delegate')
                if key in effective}

    if apply:
        with config_lock(config_path):
            effective = configure()
    else:
        effective = configure()
    return {'applied': apply, 'prepare_only': prepare_only, 'service': DEFAULT_SOURCE, **effective}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['observe', 'bootstrap', 'set-order', 'status', 'enroll'])
    parser.add_argument('--policy', type=Path, default=DEFAULT_POLICY)
    parser.add_argument('--config', type=Path, default=paths.resolve_cortex_config_path())
    parser.add_argument('--channel', help='Destination Slack channel for enroll')
    parser.add_argument('--apply', action='store_true', help='Apply enroll; default is a read-only preview')
    parser.add_argument('--prepare-only', action='store_true', help='On enroll, stage config without issuing a credential')
    parser.add_argument('--expected-revision')
    parser.add_argument('--order', nargs='+')
    parser.add_argument('--reason', default='')
    args = parser.parse_args(argv)
    if args.command == 'enroll':
        if not args.channel or not args.channel.startswith('C') or not args.channel.isalnum():
            parser.error('enroll requires a Slack channel ID')
        result = enroll(args.config, args.channel, apply=args.apply, prepare_only=args.prepare_only)
    elif args.command == 'status':
        policy = json.loads(args.policy.read_text())
        ident = policy.get('ranking_delivery_id')
        result = {'catalog_revision': policy['catalog_revision'], 'ranking_pending': policy['ranking_pending'],
                  'delivery': ranking_receipt(ServiceClient(DEFAULT_SOURCE, config_path=args.config), ident)
                  if ident else None}
    elif args.command == 'set-order':
        result = set_order(args.order or [], args.expected_revision, args.reason, args.policy)
    elif args.command == 'observe':
        client = ServiceClient(DEFAULT_SOURCE, config_path=args.config)
        result = observe_active(json.load(sys.stdin), args.policy,
                                submitter=lambda policy, path: submit_ranking(policy, path, client=client))
    else:
        result = observe(json.load(sys.stdin), args.policy, bootstrap=True)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
