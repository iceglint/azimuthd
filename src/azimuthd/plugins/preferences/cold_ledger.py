"""Cold Card & Clause-Level Fact Location Ledger for unified profile preferences.

Separates per-turn injected Hot Cards (`profile-preferences.json` `text`) from on-demand
Cold Cards (`profile-preferences-cold.json`):
  - `why`: Failure mode / incident / case motivation (why the rule exists & what degrades without it)
  - `premise`: `stable` invariant vs. `provisional` compromise (+ revisit condition)
  - `subsumed_rules`: Lower-layer / historical rules absorbed into this generative principle
  - `facts`: Compact source coordinates (`ref`, verbatim `quote`, extraction `reason`, `rev`, `at`)
"""
from __future__ import annotations
from azimuthd.core import paths

import argparse
from contextlib import closing
from copy import deepcopy
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
from typing import Any

from azimuthd.core.atomic_config import write_json
from azimuthd.core.files import atomic_write_text
from azimuthd.core.memory_domain import Address
from azimuthd.core.profile_storage import config_lock as historical_lock
from azimuthd.core.config_guard import check_file, config_lock, require_service_user
from azimuthd.core.write_provenance import audit_fields
from . import profiles

COLD_SCHEMA_VERSION = 1
VALID_STATUSES = frozenset({'active', 'subsumed', 'retired_completed', 'revoked'})
VALID_PREMISE_KINDS = frozenset({'stable', 'provisional'})
DEFAULT_PREFS_PATH = paths.resolve_state_dir() / 'profile-preferences.json'
DEFAULT_BACKUP_DIR = Path(paths.setting('CORTEX_PREFERENCE_BACKUPS', paths.resolve_state_dir() / 'slack/preference-learning/dreaming-backups'))
DEFAULT_CORE_DB = paths.resolve_core_db()
MAX_BACKUPS = 12


def rule_key(scope: str, target: str | None, block_id: str) -> str:
    return json.dumps([scope, target if scope != 'global' else None, block_id], ensure_ascii=False, separators=(',', ':'))


def parse_rule_key(key_str: str) -> tuple[str, str | None, str]:
    parsed = json.loads(key_str)
    return parsed[0], parsed[1], parsed[2]


def cold_path_for(pref_path: str | Path) -> Path:
    p = Path(pref_path)
    return p.with_name(p.stem + '-cold.json')


def empty_ledger(hot_revision: int = 0) -> dict[str, Any]:
    return {
        'schema_version': COLD_SCHEMA_VERSION,
        'hot_revision': int(hot_revision),
        'updated_at': time.time(),
        'cards': {},
    }


def infer_premise_from_text(text: str, reason: str = '') -> dict[str, str]:
    combined = f'{text}\n{reason}'
    m = re.search(r'\[暂定[:：]\s*([^\]]+)\]', text)
    if m:
        return {
            'kind': 'provisional',
            'summary': '阶段性工程或资源妥协配置',
            'revisit_when': m.group(1).strip(),
        }
    if any(tok in combined for tok in ('当前阶段暂', '现阶段暂时', '临时调度', '暂时固定', '待后续', '先使用 Doubao')):
        return {
            'kind': 'provisional',
            'summary': '受当前阶段外部接口、配额或迭代进度约束的暂定策略',
            'revisit_when': '对应外部依赖、配额条件或阶段目标变化时重评',
        }
    return {
        'kind': 'stable',
        'summary': '长期协作方法论、架构边界或目标不变量',
        'revisit_when': '',
    }


def validate_cold(data: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(data, dict) or data.get('schema_version') != COLD_SCHEMA_VERSION:
        raise ValueError('invalid cold ledger schema_version')
    if type(data.get('hot_revision')) is not int or data['hot_revision'] < 0:
        raise ValueError('invalid cold ledger hot_revision')
    cards = data.get('cards')
    if not isinstance(cards, dict):
        raise ValueError('invalid cold ledger cards')
    for k, card in cards.items():
        scope, target, bid = parse_rule_key(k)
        if scope not in ('global', 'tag', 'channel') or not isinstance(bid, str) or not bid:
            raise ValueError(f'invalid cold card key: {k}')
        if card.get('status') not in VALID_STATUSES:
            raise ValueError(f'invalid cold card status on {k}: {card.get("status")}')
        prem = card.get('premise') or {}
        if not isinstance(prem, dict) or prem.get('kind', 'stable') not in VALID_PREMISE_KINDS:
            raise ValueError(f'invalid cold card premise on {k}')
        if not isinstance(card.get('facts', []), list):
            raise ValueError(f'invalid cold card facts on {k}')
    return data


def load_cold(pref_path: str | Path) -> dict[str, Any]:
    cpath = cold_path_for(pref_path)
    if not cpath.exists():
        return empty_ledger(0)
    uid = require_service_user(cpath.parent)
    check_file(cpath, uid)
    with cpath.open('rb') as stream:
        raw = stream.read()
    return validate_cold(json.loads(raw))


def update_cold(pref_path: str | Path, mutate) -> dict[str, Any]:
    cpath = cold_path_for(pref_path)
    cpath.parent.mkdir(parents=True, exist_ok=True)
    with config_lock(cpath):
        current = load_cold(pref_path) if cpath.exists() else empty_ledger(0)
        mutate(current)
        current['updated_at'] = time.time()
        validate_cold(current)
        write_json(cpath, current)
        return load_cold(pref_path)


def _merge_facts(existing: list[dict[str, Any]], incoming: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged = list(existing)
    seen = {(f.get('ref', ''), f.get('quote', '')[:120]) for f in merged}
    for item in incoming:
        sig = (item.get('ref', ''), item.get('quote', '')[:120])
        if sig in seen:
            continue
        seen.add(sig)
        merged.append(item)
    return merged


def _candidate_facts(candidate: dict[str, Any], *, hot_revision: int, job_id: str = '', at: float | None = None) -> list[dict[str, Any]]:
    ts = at if at is not None else time.time()
    quotes_by_src: dict[str, list[str]] = {}
    for q in candidate.get('quotes') or []:
        if isinstance(q, dict) and q.get('source') and q.get('quote'):
            quotes_by_src.setdefault(q['source'], []).append(q['quote'].strip())
    facts: list[dict[str, Any]] = []
    reason = (candidate.get('reason') or '').strip()
    for src in candidate.get('sources') or []:
        qs = quotes_by_src.get(src) or ['']
        for qtxt in qs:
            facts.append({
                'ref': src,
                'quote': qtxt,
                'reason': reason,
                'job_id': job_id,
                'rev': hot_revision,
                'at': ts,
            })
    return facts


def record_candidates_in_cold(
    pref_path: str | Path,
    candidates: list[dict[str, Any]],
    *,
    hot_revision: int,
    job_id: str = '',
    at: float | None = None,
) -> dict[str, Any] | None:
    relevant = [
        c for c in candidates
        if c.get('decision') == 'promote' or (c.get('decision') == 'duplicate' and c.get('replace_id'))
    ]
    if not relevant:
        return None
    ts = at if at is not None else time.time()

    def _mutate(cold: dict[str, Any]) -> None:
        cold['hot_revision'] = max(int(cold.get('hot_revision', 0)), int(hot_revision))
        cards = cold.setdefault('cards', {})
        for c in relevant:
            scope = c['scope']
            target = c.get('target') if scope != 'global' else None
            clean_key = str(c['key'])
            while clean_key.startswith('learned-'):
                clean_key = clean_key[len('learned-'):]
            bid = c.get('replace_id') or f'learned-{clean_key}'
            rk = rule_key(scope, target, bid)
            existing = cards.get(rk) or {
                'scope': scope,
                'target': target,
                'id': bid,
                'status': 'active',
                'superseded_by': None,
                'why': '',
                'premise': {'kind': 'stable', 'summary': '', 'revisit_when': ''},
                'subsumed_rules': [],
                'facts': [],
                'updated_at': ts,
            }
            new_facts = _candidate_facts(c, hot_revision=hot_revision, job_id=job_id, at=ts)
            existing['facts'] = _merge_facts(existing.get('facts', []), new_facts)
            reason = (c.get('reason') or '').strip()
            if c.get('decision') == 'promote':
                if c.get('action') == 'remove':
                    existing['status'] = 'revoked'
                    if reason:
                        existing['why'] = f"{existing.get('why', '').strip()}\n[撤销依据 rev={hot_revision}] {reason}".strip()
                else:
                    existing['status'] = 'active'
                    existing['superseded_by'] = None
                    if reason:
                        if not existing.get('why'):
                            existing['why'] = reason
                        elif reason not in existing['why']:
                            existing['why'] = f"{existing['why'].rstrip()}\n[演进补充 rev={hot_revision}] {reason}"
                    existing['premise'] = infer_premise_from_text(c.get('text', ''), reason)
            existing['updated_at'] = ts
            cards[rk] = existing

    return update_cold(pref_path, _mutate)


def save_dreaming_backup(
    pref_path: str | Path,
    backup_dir: str | Path = DEFAULT_BACKUP_DIR,
    *,
    label: str = 'dreaming',
    hot: dict[str, Any] | None = None,
) -> Path:
    pref_path = Path(pref_path)
    backup_dir = Path(backup_dir)
    backup_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(backup_dir, 0o700)
    hot = profiles.load(pref_path) if hot is None else hot
    cold = load_cold(pref_path)
    rev = hot['revision']
    stamp = datetime.now(timezone(timedelta(hours=8))).strftime('%Y%m%d-%H%M%S')
    out = backup_dir / f'rev-{rev:05d}-{stamp}-{label}.json'
    payload = {
        'saved_at': time.time(),
        'label': label,
        'revision': rev,
        'hot': hot,
        'cold': cold,
    }
    write_json(out, payload)
    backups = sorted(backup_dir.glob('rev-*.json'), key=lambda p: p.stat().st_mtime, reverse=True)
    for stale in backups[MAX_BACKUPS:]:
        stale.unlink(missing_ok=True)
    return out


def rollback_to_revision(
    pref_path: str | Path,
    to_revision: int,
    *,
    backup_dir: str | Path = DEFAULT_BACKUP_DIR,
    cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    pref_path = Path(pref_path)
    backup_dir = Path(backup_dir)
    candidates = sorted(backup_dir.glob(f'rev-{int(to_revision):05d}-*.json'), reverse=True)
    if not candidates:
        raise ValueError(f'no dreaming backup found for revision {to_revision} in {backup_dir}')
    bundle = json.loads(candidates[0].read_text(encoding='utf-8'))
    from azimuthd.core.plugin_registry import call

    before, after = ProfileLedger(pref_path).restore(bundle, int(to_revision), cfg=cfg)
    notify = call(cfg, "preference_notifications")
    if notify is not None:
        notify.committed_change(pref_path, before, after)
    return {
        'ok': True,
        'restored_from_revision': to_revision,
        'new_revision': after['revision'],
        'backup_file': str(candidates[0]),
    }


def _resolve_trace_hint(ref: str, core_db: Path = DEFAULT_CORE_DB) -> dict[str, str]:
    pieces = str(ref).split(':')
    channel, ts = '', ''
    if len(pieces) == 3 and pieces[1].startswith(('C', 'G')) and re.fullmatch(r'\d+\.\d+', pieces[2]):
        channel, ts = pieces[1], pieces[2]
    elif len(pieces) == 4 and pieces[0] == 'slack' and pieces[2].startswith(('C', 'G')) and re.fullmatch(r'\d+\.\d+', pieces[3]):
        channel, ts = pieces[2], pieces[3]
    elif len(pieces) >= 5 and pieces[0] == 'slack' and pieces[2].startswith(('C', 'G')) and re.fullmatch(r'\d+\.\d+', pieces[-1]):
        channel, ts = pieces[2], pieces[-1]
    elif len(pieces) in (3, 4) and pieces[0] == 'qq' and pieces[1].isdigit():
        gid, mid = pieces[1], pieces[2]
        return {
            'location': f'QQ群 {gid} message_id={mid}',
            'source_session': f'qq:{gid}',
        }

    if channel and ts:
        url = f"https://app.slack.com/archives/{channel}/p{ts.replace('.', '')}"
        session_id = ''
        if core_db.is_file():
            try:
                from azimuthd.core.task_queries import input_session_for_native_message
                session_id = input_session_for_native_message(core_db, f'slack:%:{channel}:%', ts) or ''
            except sqlite3.Error:
                pass
        return {'location': url, 'source_session': session_id}
    return {'location': str(ref), 'source_session': ''}


def query_why(
    pref_path: str | Path = DEFAULT_PREFS_PATH,
    query: str = '',
    *,
    layer: str = '',
    provisional_only: bool = False,
    include_inactive: bool = False,
    limit: int = 10,
    max_facts: int = 6,
) -> dict[str, Any]:
    pref_path = Path(pref_path)
    hot = profiles.load(pref_path)
    cold = load_cold(pref_path)
    cards = cold.get('cards', {})
    profile_names = {cid: rec['name'] for cid, rec in hot.get('profiles', {}).items()}

    hot_map: dict[str, dict[str, Any]] = {}
    for blk in hot.get('global', []):
        hot_map[rule_key('global', None, blk['id'])] = {'scope': 'global', 'target': None, 'block': blk}
    for tag, spec in hot.get('tags', {}).items():
        for blk in spec.get('blocks', []):
            hot_map[rule_key('tag', tag, blk['id'])] = {'scope': 'tag', 'target': tag, 'block': blk}
    for cid, blks in hot.get('channels', {}).items():
        for blk in blks:
            hot_map[rule_key('channel', cid, blk['id'])] = {'scope': 'channel', 'target': cid, 'block': blk}

    all_keys = list(dict.fromkeys([*hot_map.keys(), *cards.keys()]))
    q_lower = query.strip().casefold()
    layer_norm = layer.strip()

    matched: list[dict[str, Any]] = []
    for rk in all_keys:
        scope, target, bid = parse_rule_key(rk)
        h_entry = hot_map.get(rk)
        c_entry = cards.get(rk) or {}
        is_active = h_entry is not None
        status = 'active' if is_active else c_entry.get('status', 'retired_completed')
        if not include_inactive and not is_active:
            continue

        if layer_norm:
            if layer_norm == 'global' and scope != 'global':
                continue
            elif layer_norm.startswith('tag:') and not (scope == 'tag' and target == layer_norm.split(':', 1)[1]):
                continue
            elif layer_norm.startswith('channel:'):
                want = layer_norm.split(':', 1)[1]
                ch_name = profile_names.get(target or '', '')
                if scope != 'channel' or (target != want and ch_name.casefold() != want.casefold()):
                    continue

        premise = c_entry.get('premise') or infer_premise_from_text((h_entry or {}).get('block', {}).get('text', ''))
        if provisional_only and premise.get('kind') != 'provisional':
            continue

        hot_text = (h_entry or {}).get('block', {}).get('text', '')
        why_text = c_entry.get('why', '')
        subsumed = c_entry.get('subsumed_rules', [])
        facts = c_entry.get('facts', [])

        if q_lower:
            haystack_parts = [
                bid,
                scope,
                target or '',
                profile_names.get(target or '', ''),
                hot_text,
                why_text,
                premise.get('summary', ''),
                premise.get('revisit_when', ''),
                ' '.join(subsumed),
                ' '.join(f"{f.get('ref', '')} {f.get('quote', '')} {f.get('reason', '')} {f.get('clause', '')}" for f in facts),
            ]
            haystack = '\n'.join(haystack_parts).casefold()
            if q_lower not in haystack:
                continue
            score = (
                (100 if q_lower == bid.casefold() else 0)
                + (50 if q_lower in bid.casefold() else 0)
                + (30 if q_lower in hot_text.casefold() else 0)
                + (20 if q_lower in why_text.casefold() else 0)
                + (15 if any(q_lower in s.casefold() for s in subsumed) else 0)
                + (10 if is_active else 0)
            )
        else:
            score = 10 if is_active else 0

        label = (
            'global'
            if scope == 'global'
            else (f'tag:{target}' if scope == 'tag' else f"channel:{profile_names.get(target or '', target)}({target})")
        )
        enriched_facts = []
        selected_facts = facts
        if q_lower:
            matching_facts = [
                f for f in facts
                if q_lower in f"{f.get('ref', '')} {f.get('quote', '')} {f.get('reason', '')} {f.get('clause', '')}".casefold()
            ]
            if matching_facts:
                selected_facts = matching_facts + [f for f in facts if f not in matching_facts]
        for f in selected_facts[:max_facts]:
            nav = _resolve_trace_hint(f.get('ref', ''))
            enriched_facts.append({**f, **nav})

        matched.append({
            '_score': score,
            'rule_key': rk,
            'layer': label,
            'id': bid,
            'status': status,
            'superseded_by': c_entry.get('superseded_by'),
            'hot_text': hot_text,
            'why': why_text,
            'premise': premise,
            'subsumed_count': len(subsumed),
            'subsumed_rules': subsumed[:15],
            'facts_total': len(facts),
            'facts': enriched_facts,
        })

    matched.sort(key=lambda item: (-item['_score'], item['layer'], item['id']))
    results = [{k: v for k, v in item.items() if k != '_score'} for item in matched[:limit]]
    return {
        'hot_revision': hot['revision'],
        'cold_hot_revision': cold.get('hot_revision', 0),
        'query': query,
        'matched_total': len(matched),
        'showing': len(results),
        'results': results,
    }


def format_why_markdown(report: dict[str, Any]) -> str:
    lines = [
        f"# Preference Provenance & Cold Card Lookup (`rev={report['hot_revision']}` | matched `{report['matched_total']}`, showing `{report['showing']}`)"
    ]
    if not report['results']:
        lines.append('\n未命中匹配的偏好规则或冷卡记录（可加 `--retired` 检索已归并/已结项退役的历史条目）。')
        return '\n'.join(lines)
    for idx, item in enumerate(report['results'], 1):
        prem = item['premise']
        p_badge = f"provisional (重评条件: {prem.get('revisit_when') or prem.get('summary')})" if prem.get('kind') == 'provisional' else 'stable (长期不变量)'
        lines.append(f"\n## {idx}. `[{item['layer']}]` `{item['id']}` — 状态: `{item['status']}` | 前提: `{p_badge}`")
        if item.get('superseded_by'):
            lines.append(f"- **上位承接规则**: `{item['superseded_by']}`")
        if item.get('hot_text'):
            lines.append(f"- **当前热卡（随轮注入）**:\n  > " + '\n  > '.join(item['hot_text'].splitlines()))
        if item.get('why'):
            lines.append(f"- **立规动因与反事实退化（Cold Why）**:\n  {item['why']}")
        if item.get('subsumed_rules'):
            preview = ', '.join(f'`{s}`' for s in item['subsumed_rules'][:8])
            more = f" 等共 {item['subsumed_count']} 条" if item['subsumed_count'] > 8 else ''
            lines.append(f"- **已吸收下位碎片规则**: {preview}{more}")
        if item.get('facts'):
            lines.append(f"- **事实坐标与原话引文（展示 `{len(item['facts'])}/{item['facts_total']}` 条）**:")
            for f in item['facts']:
                clause = f"[{f['clause']}] " if f.get('clause') else ''
                q_short = (f.get('quote') or '').replace('\n', ' ').strip()
                if len(q_short) > 220:
                    q_short = q_short[:220] + '…'
                r_short = (f.get('reason') or '').replace('\n', ' ').strip()
                if len(r_short) > 220:
                    r_short = r_short[:220] + '…'
                lines.append(f"  * {clause}`{f.get('ref')}` ({f.get('location', '')})")
                if q_short:
                    lines.append(f"    - 原话: 「{q_short}」")
                if r_short:
                    lines.append(f"    - 判据: {r_short}")
                if f.get('source_session'):
                    lines.append(f"    - 会话: `{f['source_session']}`")
    return '\n'.join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Query Cortex preference Hot/Cold cards, rationale, premises, and fact coordinates.')
    parser.add_argument('query', nargs='?', default='', help='Keyword, block ID, quote fragment, or channel name')
    parser.add_argument('--file', type=Path, default=DEFAULT_PREFS_PATH, help='Path to profile-preferences.json')
    parser.add_argument('--layer', default='', help='Filter by layer: global, tag:<name>, or channel:<id_or_name>')
    parser.add_argument('--provisional', action='store_true', help='Only show provisional/temporary compromises ([暂定])')
    parser.add_argument('--retired', action='store_true', help='Include subsumed, retired_completed, and revoked historical rules')
    parser.add_argument('--limit', type=int, default=8, help='Max rules to return')
    parser.add_argument('--max-facts', type=int, default=5, help='Max fact citations per rule')
    parser.add_argument('--json', action='store_true', help='Emit machine-readable JSON')
    args = parser.parse_args(argv)

    include_inactive = args.retired or bool(args.query.strip())
    report = query_why(
        args.file,
        args.query,
        layer=args.layer,
        provisional_only=args.provisional,
        include_inactive=include_inactive,
        limit=args.limit,
        max_facts=args.max_facts,
    )
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(format_why_markdown(report))
    return 0


def _read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def _validate(hot):
    # Profiles already register channel IDs. A standalone store may belong to
    # another adapter: validate the shape, not a particular platform's ID grammar.
    return profiles.validate(hot, channel_validator=lambda value: profiles._string(value, 'channel ID'))


def _entries(hot):
    yield 'global', None, hot['global']
    for tag, data in hot['tags'].items():
        yield 'tag', tag, data['blocks']
    for channel, blocks in hot['channels'].items():
        yield 'channel', channel, blocks


def _scope(layer, target):
    return layer if target is None else f'{layer}:{target}'


def _index(hot):
    return {Address(_scope(layer, target), block['id']): (layer, target, block)
            for layer, target, blocks in _entries(hot) for block in blocks}


def _preserve_revocations(hot, cold, current_hot, current_cold):
    """Whole-store rollback restores content, not grants that were revoked later."""
    current_history = current_hot.get('rule_history', {})
    current_cards = current_cold['cards']
    historical_retirements = {'retired_completed', 'subsumed'}
    active = {rule_key(layer, target, b['id']) for layer, target, blocks in _entries(current_hot) for b in blocks}
    revoked = {
        key for key in current_history.keys() | current_cards.keys()
        if key not in active and (
            current_cards.get(key, {}).get('status') == 'revoked'
            or (current_history.get(key, {}).get('removed')
                and current_cards.get(key, {}).get('status') not in historical_retirements)
        )
    }
    if not revoked:
        return
    for layer, target, blocks in _entries(hot):
        blocks[:] = [b for b in blocks if rule_key(layer, target, b['id']) not in revoked]
    history = hot.setdefault('rule_history', {})
    for key in revoked:
        history[key] = {'sources': deepcopy(current_history.get(key, {}).get('sources', [])), 'removed': True}
        if key in current_cards or key in cold['cards']:
            # Keep the current cold card verbatim when it already records
            # the revocation. Older history-only removals may need a status.
            card = deepcopy(current_cards.get(key) or cold['cards'][key])
            if card['status'] != 'revoked':
                card.update(status='revoked', superseded_by=None)
            cold['cards'][key] = card


def _select_layer(hot, scope=None, layer=None, target=None):
    if scope is not None:
        from_scope, _, name = scope.partition(':')
        if layer and layer != from_scope or target and target != name:
            raise ValueError('--scope conflicts with --layer/--target')
        layer, target = from_scope, name or None
    layer = layer or 'global'
    if layer == 'global' and target is None:
        return layer, None
    if layer == 'tag' and target in hot['tags']:
        return layer, target
    if layer == 'channel':
        matches = [channel for channel, profile in hot['profiles'].items()
                   if target == channel or target in (profile['name'], *profile['aliases'])]
        if len(matches) == 1:
            return layer, matches[0]
    raise ValueError('choose a registered scope: global, tag:NAME or channel:ID (or --layer/--target)')


class ProfileLedger:
    def __init__(self, path):
        self.path = path.resolve()
        self.cold_path = cold_path_for(self.path)
        self.log = self.path.with_name('preference-changelog.jsonl')
        self.backups = self.path.parent / 'dreaming-backups'
        self.pending = self.path.with_name('preference-cli-journal.json')

    def _read(self):
        hot = _validate(_read(self.path))
        cold = load_cold(self.path) if self.cold_path.exists() else empty_ledger(hot['revision'])
        raw = self.log.read_text(encoding='utf-8') if self.log.exists() else ''
        rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
        return hot, cold, raw, rows

    def _finish(self, packet, hot, raw, rows):
        revision = packet['hot']['revision']
        if hot['revision'] not in (revision - 1, revision):
            raise ValueError('pending preference edit conflicts with a later profile writer')
        if hot['revision'] == revision and hot != packet['hot']:
            raise ValueError('pending preference edit conflicts with another profile writer at this revision')
        write_json(self.cold_path, packet['cold'])
        if hot['revision'] < revision:
            write_json(self.path, packet['hot'])
        row = packet['audit']
        if row not in rows:
            line = json.dumps(row, ensure_ascii=False)
            prefix = raw if not raw or raw.endswith('\n') else raw + '\n'
            atomic_write_text(self.log, prefix + line + '\n', mode=0o600)
        self.pending.unlink()

    def _read_locked(self, *, recover=False):
        if recover:
            # The guarded writer would reject this anyway. Do it before
            # preparing the journal or changing the cold counterpart.
            check_file(self.path, require_service_user(self.path.parent))
        hot, cold, raw, rows = self._read()
        if self.pending.exists():
            if not recover:
                raise ValueError('pending profile preference edit; the next write will finish it before applying changes')
            self._finish(_read(self.pending), hot, raw, rows)
            hot, cold, raw, rows = self._read()
        return hot, cold, raw, rows

    def read(self):
        with historical_lock(self.path), config_lock(self.path), config_lock(self.cold_path):
            return self._read_locked()

    def _backup(self, revision):
        exact = self.backups / f'rev-{revision}.json'
        cli = self.backups / f'rev-{revision:05d}-cli.json'
        candidates = [cli, exact, *sorted(self.backups.glob(f'rev-{revision:05d}-*.json'), reverse=True)]
        for path in candidates:
            if path.is_file():
                bundle = _read(path)
                if bundle.get('hot', {}).get('revision') != revision:
                    raise ValueError(f'backup does not contain revision {revision}')
                return _validate(bundle['hot']), validate_cold(bundle['cold'])
        raise ValueError(f'no legacy backup for revision {revision}')

    def change(self, args, provenance):
        with historical_lock(self.path), config_lock(self.path), config_lock(self.cold_path):
            hot, cold, raw, rows = self._read_locked(recover=True)
            old_hot, old_cold = deepcopy(hot), deepcopy(cold)
            current = hot['revision']
            previous = None
            affected = []
            if args.action == 'rollback':
                if not 1 <= args.to < current:
                    raise ValueError('choose an earlier profile revision')
                previous = self._backup(args.to)
            if previous and args.key is None:
                hot, cold = previous
                if any(hot[name] != old_hot[name] for name in ('team_id', 'owner_user_id')):
                    raise ValueError('legacy backup belongs to a different store')
                _preserve_revocations(hot, cold, old_hot, old_cold)
                before, after = _index(old_hot), _index(hot)
                affected = sorted((key for key in before.keys() | after.keys() if before.get(key) != after.get(key)),
                                  key=lambda a: (a.scope, a.key))
            else:
                index = _index(hot)
                if args.scope or args.layer or args.target or args.action == 'set':
                    layer, target = _select_layer(hot, args.scope, args.layer, args.target)
                else:
                    matches = [value[:2] for a, value in index.items() if a.key == args.key]
                    if not matches and previous:
                        matches = [value[:2] for a, value in _index(previous[0]).items() if a.key == args.key]
                    if len(matches) != 1:
                        raise ValueError('entry missing or ambiguous; specify --scope')
                    layer, target = matches[0]
                address = Address(_scope(layer, target), args.key)
                affected = [address]
                blocks = profiles._target_blocks(hot, layer, target)
                key = rule_key(layer, target, args.key)
                former = index.get(address)
                card = cold['cards'].get(key, {})
                history = list(card.get('history', []))
                if former or card:
                    history.append({'revision': current, 'value': former[2] if former else None,
                                    'metadata': {k: v for k, v in card.items() if k != 'history'}})
                meta = {**card, 'scope': layer, 'target': target, 'id': args.key, 'history': history}
                if args.action == 'set':
                    if args.value_json is not None:
                        raise ValueError('legacy preferences require --text')
                    block = {'id': args.key, 'text': args.text, 'sources': [provenance['source_ref']]}
                    retained = profiles.projection_fields(former[2]) if former else {}
                    explicit = getattr(args, 'projection_json', None)
                    if explicit is not None:
                        explicit = json.loads(explicit)
                        if not isinstance(explicit, dict) or explicit.keys() - profiles.PROJECTION_FIELDS:
                            raise ValueError('expected a projection metadata object')
                        retained = explicit
                    elif former and args.text != former[2]['text'] and 'summary' in retained:
                        # Keep the old summary in history, but never inject it for a different text.
                        retained.pop('summary')
                    block.update(retained)
                    meta.update(provenance, updated_by=provenance['actor'], status='active', superseded_by=None,
                                why=provenance.get('why', ''), premise=infer_premise_from_text(args.text, provenance.get('why', '')))
                    history_sources = block['sources']
                elif previous:
                    prior_hot, prior_cold = previous
                    if any(prior_hot[name] != hot[name] for name in ('team_id', 'owner_user_id')):
                        raise ValueError('legacy backup belongs to a different store')
                    restored = _index(prior_hot).get(address)
                    if not former and not restored:
                        raise ValueError('entry absent in both current and target revision')
                    block = deepcopy(restored[2]) if restored else None
                    old_meta = prior_cold['cards'].get(key, {})
                    meta = {**old_meta, 'history': history, 'scope': layer, 'target': target,
                            'id': args.key, 'status': old_meta.get('status', 'active') if block else 'revoked'}
                    history_sources = block['sources'] if block else [provenance['source_ref']]
                else:
                    if not former:
                        raise ValueError('preference entry not found')
                    block = None
                    meta.update(provenance, updated_by=provenance['actor'], status='revoked')
                    history_sources = [provenance['source_ref']]
                if former:
                    position = blocks.index(former[2])
                    if block is None:
                        blocks.pop(position)
                    else:
                        blocks[position] = block
                elif block is not None:
                    blocks.append(block)
                for field in profiles.PROJECTION_FIELDS:
                    meta.pop(field, None)
                meta.update(profiles.projection_fields(block or (former[2] if former else {})))
                cold['cards'][key] = meta
                # Existing prompt resolver expects only these two keys.
                hot.setdefault('rule_history', {})[key] = {'sources': history_sources, 'removed': block is None}

            hot['revision'] = cold['hot_revision'] = current + 1
            cold['updated_at'] = provenance['updated_at']
            _validate(hot)
            validate_cold(cold)
            row = {'action': args.action, 'revision': current + 1,
                   'addresses': [asdict(a) for a in affected], **provenance}
            if previous:
                row['to_revision'] = args.to
                row['whole_store'] = args.key is None
            self._commit(hot, cold, old_hot, old_cold, raw, rows, row)
            return row

    def _commit(self, hot, cold, old_hot, old_cold, raw, rows, row):
        self.backups.mkdir(mode=0o700, exist_ok=True)
        current = old_hot['revision']
        backup = self.backups / f'rev-{current:05d}-cli.json'
        if not backup.exists():
            write_json(backup, {'revision': current, 'hot': old_hot, 'cold': old_cold})
        packet = {'hot': hot, 'cold': cold, 'audit': row}
        write_json(self.pending, packet)
        self._finish(packet, old_hot, raw, rows)

    def restore(self, bundle, revision, *, cfg=None):
        """Use the same journal for a whole-ledger Dreaming rollback."""
        with historical_lock(self.path), config_lock(self.path), config_lock(self.cold_path):
            old_hot, old_cold, raw, rows = self._read_locked(recover=True)
            hot, cold = deepcopy(bundle['hot']), deepcopy(bundle['cold'])
            identity = ('team_id', 'owner_user_id')
            if any(hot[key] != old_hot[key] or (cfg and hot[key] != cfg[key]) for key in identity):
                raise ValueError('backup belongs to a different profile registry')
            if hot['revision'] != revision or not 1 <= revision < old_hot['revision']:
                raise ValueError('choose an earlier profile revision')
            _preserve_revocations(hot, cold, old_hot, old_cold)
            hot['revision'] = cold['hot_revision'] = old_hot['revision'] + 1
            row = {'action': 'rollback', 'revision': hot['revision'], 'to_revision': revision,
                   'whole_store': True, **audit_fields('dreaming', 'operator')}
            cold['updated_at'] = row['updated_at']
            _validate(hot)
            validate_cold(cold)
            self._commit(hot, cold, old_hot, old_cold, raw, rows, row)
            return old_hot, hot

    def recover_locked(self):
        """Finish a pending pair before an ordinary hot write advances revision."""
        if self.pending.exists():
            with config_lock(self.cold_path):
                self._read_locked(recover=True)

    @staticmethod
    def entries(hot, cold, *, include_cold=False):
        index = _index(hot)
        for address, (layer, target, block) in index.items():
            yield address, block, cold['cards'].get(rule_key(layer, target, address.key), {})
        if include_cold:
            for card_key, card in cold['cards'].items():
                layer, target, key = json.loads(card_key)
                address = Address(_scope(layer, target), key)
                if address not in index:
                    yield address, {}, card


if __name__ == '__main__':
    raise SystemExit(main())
