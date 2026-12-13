"""Authoritative external `mode='display'` lookup and scope-safe projection for QQ groups."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
from typing import Any

from cortex_qq.protocol.identities import extract_receipt_message_ids, signed_message_id

SQLITE_TIMEOUT_SECONDS = 15


@dataclass(frozen=True)
class ExternalDisplayRecord:
    delivery_id: str
    source_session: str
    request_key: str
    title: str
    source_label: str
    created: float
    updated: float
    root_mid: str
    message_ids: tuple[str, ...]
    full_text: str
    part_texts_by_mid: Mapping[str, str]


def is_same_group_session(group_id: str, session_id: str | None) -> bool:
    """Return True when `session_id` belongs to the target QQ group's own conversations."""
    gid = str(group_id or '').strip()
    sid = str(session_id or '').strip()
    if not gid or not sid:
        return False
    return (
        sid == f'qq:{gid}'
        or sid.startswith(f'qq:{gid}:g:')
        or sid.startswith(f'qq:{gid}:s:')
        or sid.startswith(f'qq:{gid}:req:')
        or sid.startswith(f'qq:obs:{gid}')
    )


def _is_internal_ephemeral_key(request_key: str) -> bool:
    key = str(request_key or '').strip()
    return key.startswith(('commentary:', 'activity:', 'control:', 'announce:', 'thread-runtime:'))


def _extract_safe_semantic_texts(raw_parts: str | None) -> list[str]:
    """Extract ONLY inline `text`/`markdown` strings from `deliveries.parts` (never reading `path`)."""
    if not raw_parts:
        return []
    try:
        parsed = json.loads(raw_parts)
    except ValueError:
        return []
    if not isinstance(parsed, list):
        return []
    blocks: list[str] = []
    for part in parsed:
        if not isinstance(part, Mapping):
            continue
        if part.get('kind') in {'text', 'markdown'}:
            txt = str(part.get('text') or '').strip()
            if txt:
                blocks.append(txt)
        else:
            blocks.append('')
    return blocks


def _build_records_from_rows(group_id: str, rows: Sequence[sqlite3.Row | tuple[Any, ...]]) -> list[ExternalDisplayRecord]:
    gid = str(group_id or '').strip()
    grouped: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for row in rows:
        did = str(row['delivery_id'] or '')
        if not did:
            continue
        source_session = str(row['source_session'] or '').strip()
        request_key = str(row['request_key'] or '').strip()
        if is_same_group_session(gid, source_session) or _is_internal_ephemeral_key(request_key):
            continue
        try:
            receipt = json.loads(row['receipt'] or '{}')
        except ValueError:
            continue
        mids = extract_receipt_message_ids(receipt if isinstance(receipt, Mapping) else None)
        if not mids:
            continue
        bucket = grouped.get(did)
        if bucket is None:
            try:
                req = json.loads(row['request'] or '{}') if row['request'] else {}
            except ValueError:
                req = {}
            if not isinstance(req, Mapping):
                req = {}
            bucket = {
                'delivery_id': did,
                'source_session': source_session,
                'request_key': request_key,
                'title': str(req.get('title') or '').strip(),
                'source_label': str(req.get('source_label') or '').strip(),
                'created': float(row['created'] or 0.0),
                'updated': float(row['updated'] or row['created'] or 0.0),
                'raw_parts': row['parts'],
                'ordinal_mids': [],
            }
            grouped[did] = bucket
            order.append(did)
        bucket['ordinal_mids'].append((int(row['ordinal'] or 0), mids))

    records: list[ExternalDisplayRecord] = []
    for did in order:
        b = grouped[did]
        ord_mids: list[tuple[int, list[str]]] = sorted(b['ordinal_mids'], key=lambda item: item[0])
        all_mids: list[str] = []
        for _, mlist in ord_mids:
            for m in mlist:
                if m not in all_mids:
                    all_mids.append(m)
        if not all_mids:
            continue
        part_blocks = _extract_safe_semantic_texts(b['raw_parts'])
        non_empty_blocks = [t for t in part_blocks if t]
        full_text = '\n\n'.join(non_empty_blocks).strip()
        part_texts_by_mid: dict[str, str] = {}
        if len(part_blocks) == len(ord_mids):
            for idx, (_, mlist) in enumerate(ord_mids):
                ptxt = part_blocks[idx]
                if ptxt and mlist:
                    part_texts_by_mid[mlist[0]] = ptxt
        records.append(
            ExternalDisplayRecord(
                delivery_id=did,
                source_session=b['source_session'],
                request_key=b['request_key'],
                title=b['title'],
                source_label=b['source_label'],
                created=b['created'],
                updated=b['updated'],
                root_mid=all_mids[0],
                message_ids=tuple(all_mids),
                full_text=full_text,
                part_texts_by_mid=part_texts_by_mid,
            )
        )
    return records


def load_external_display_records(
    db_or_path: sqlite3.Connection | Path | str | None,
    group_id: str,
    *,
    since_updated: float | None = None,
) -> list[ExternalDisplayRecord]:
    """Load delivered external `mode='display'` records targeting QQ `group_id`."""
    gid = str(group_id or '').strip()
    if not gid or db_or_path is None:
        return []

    def _query(conn: sqlite3.Connection) -> list[sqlite3.Row]:
        sql = (
            "SELECT d.delivery_id, d.source_session, d.request_key, d.parts, d.request, "
            "       d.created, d.updated, dp.ordinal, dp.receipt "
            "FROM deliveries d "
            "JOIN delivery_parts dp ON dp.delivery_id = d.delivery_id "
            "WHERE d.mode = 'display' "
            "  AND json_extract(d.target, '$.platform') = 'qq' "
            "  AND json_extract(d.target, '$.channel') = ? "
            "  AND dp.state = 'delivered' "
            "  AND dp.receipt IS NOT NULL "
        )
        params: list[Any] = [gid]
        if since_updated is not None and since_updated > 0:
            sql += "  AND d.updated >= ? "
            params.append(float(since_updated))
        sql += "ORDER BY d.created ASC, dp.ordinal ASC"
        return conn.execute(sql, tuple(params)).fetchall()

    if isinstance(db_or_path, sqlite3.Connection):
        old_factory = db_or_path.row_factory
        db_or_path.row_factory = sqlite3.Row
        try:
            rows = _query(db_or_path)
        except sqlite3.Error:
            return []
        finally:
            db_or_path.row_factory = old_factory
        return _build_records_from_rows(gid, rows)

    raw_str = str(db_or_path)
    if not raw_str or raw_str == ':memory:':
        return []
    path = Path(raw_str)
    if not path.is_file():
        return []
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=SQLITE_TIMEOUT_SECONDS)) as conn:
            conn.row_factory = sqlite3.Row
            rows = _query(conn)
    except sqlite3.Error:
        return []
    return _build_records_from_rows(gid, rows)


def index_external_displays_by_mid(records: Sequence[ExternalDisplayRecord]) -> dict[str, ExternalDisplayRecord]:
    by_mid: dict[str, ExternalDisplayRecord] = {}
    for rec in records:
        for mid in rec.message_ids:
            by_mid[mid] = rec
    return by_mid


def lookup_external_display_by_message_id(
    db_or_path: sqlite3.Connection | Path | str | None,
    group_id: str,
    message_id: Any,
) -> ExternalDisplayRecord | None:
    """Resolve one QQ `message_id` to its full `ExternalDisplayRecord` if it came from an external `display`."""
    gid = str(group_id or '').strip()
    mid = signed_message_id(message_id)
    raw_mid = str(message_id or '').strip()
    candidates = [m for m in dict.fromkeys([mid, raw_mid]) if m]
    if not gid or not candidates or db_or_path is None:
        return None

    def _find_delivery_ids(conn: sqlite3.Connection) -> list[str]:
        dids: list[str] = []
        for needle in candidates:
            rows = conn.execute(
                """
                SELECT DISTINCT d.delivery_id
                FROM delivery_parts dp
                JOIN deliveries d ON d.delivery_id = dp.delivery_id
                WHERE d.mode = 'display'
                  AND json_extract(d.target, '$.platform') = 'qq'
                  AND json_extract(d.target, '$.channel') = ?
                  AND dp.state = 'delivered'
                  AND dp.receipt IS NOT NULL
                  AND instr(dp.receipt, ?) > 0
                ORDER BY d.created DESC
                """,
                (gid, needle),
            ).fetchall()
            for r in rows:
                did = str(r[0] or '')
                if did and did not in dids:
                    dids.append(did)
        return dids

    def _load_for_dids(conn: sqlite3.Connection, dids: Sequence[str]) -> ExternalDisplayRecord | None:
        if not dids:
            return None
        placeholders = ','.join('?' for _ in dids)
        rows = conn.execute(
            f"""
            SELECT d.delivery_id, d.source_session, d.request_key, d.parts, d.request,
                   d.created, d.updated, dp.ordinal, dp.receipt
            FROM deliveries d
            JOIN delivery_parts dp ON dp.delivery_id = d.delivery_id
            WHERE d.delivery_id IN ({placeholders})
              AND dp.state = 'delivered'
              AND dp.receipt IS NOT NULL
            ORDER BY d.created DESC, dp.ordinal ASC
            """,
            tuple(dids),
        ).fetchall()
        for rec in _build_records_from_rows(gid, rows):
            if any(c in rec.message_ids for c in candidates):
                return rec
        return None

    if isinstance(db_or_path, sqlite3.Connection):
        old_factory = db_or_path.row_factory
        db_or_path.row_factory = sqlite3.Row
        try:
            return _load_for_dids(db_or_path, _find_delivery_ids(db_or_path))
        except sqlite3.Error:
            return None
        finally:
            db_or_path.row_factory = old_factory

    raw_str = str(db_or_path)
    if not raw_str or raw_str == ':memory:':
        return None
    path = Path(raw_str)
    if not path.is_file():
        return None
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=SQLITE_TIMEOUT_SECONDS)) as conn:
            conn.row_factory = sqlite3.Row
            return _load_for_dids(conn, _find_delivery_ids(conn))
    except sqlite3.Error:
        return None


def readable_external_source(record: ExternalDisplayRecord, *, is_public: bool, is_semi_public: bool, visible_source_groups=None) -> str:
    """Derive a scope-safe human-readable source name without leaking restricted session IDs."""
    if is_public:
        return ''
    if record.source_label:
        return record.source_label
    sid = record.source_session
    if sid.startswith('companion:'):
        return sid.split(':', 1)[1].split(':', 1)[0] or 'companion'
    if sid.startswith('qq:'):
        rest = sid.removeprefix('qq:')
        src_gid = rest.split(':', 1)[0]
        return (visible_source_groups or {}).get(src_gid) or (f'qq:{src_gid}' if not is_semi_public else '关联群推送')
    if sid.startswith('slack:'):
        return '关联工作流简报' if is_semi_public else sid
    return '外部推送' if is_semi_public else (sid or '外部推送')


def format_external_display_header(
    record: ExternalDisplayRecord,
    *,
    message_id: str = '',
    is_public: bool = False,
    is_semi_public: bool = False,
    visible_source_groups: Mapping[str, str] | None = None,
) -> str:
    clean_mid = signed_message_id(message_id) or str(message_id or '').strip()
    total = len(record.message_ids)
    page_idx = (record.message_ids.index(clean_mid) + 1) if clean_mid in record.message_ids else 1
    page_tag = f'第 {page_idx}/{total} 页' if total > 1 else ''

    if is_public:
        parts = ['系统推送']
        label = record.title or record.source_label
        if label:
            parts.append(label)
        if page_tag:
            parts.append(page_tag)
        return '[' + ' | '.join(parts) + ']'

    fields = ['外部推送']
    src_name = readable_external_source(record, is_public=False, is_semi_public=is_semi_public, visible_source_groups=visible_source_groups)
    if src_name:
        fields.append(f'来源: {src_name}')
    if record.title and record.title != src_name:
        fields.append(f'标题: {record.title}')
    if page_tag:
        fields.append(page_tag)
    if not is_semi_public and record.source_session:
        fields.append(f'source_session={record.source_session}')
    elif is_semi_public and record.source_session.startswith('qq:'):
        gid = record.source_session.split(':')[1]
        if gid in (visible_source_groups or {}):
            fields.append(f'协作QQ群={gid}')
    return '[' + ' | '.join(fields) + ']'


def enrich_external_display_entry(
    entry: Mapping[str, Any],
    record: ExternalDisplayRecord,
    *,
    is_public: bool = False,
    is_semi_public: bool = False,
    visible_source_groups: Mapping[str, str] | None = None,
    include_full_text_on_non_root: bool = False,
) -> dict[str, Any]:
    """Attach scope-safe provenance header and rendered-markdown source text onto one QQ message entry."""
    from cortex_qq.context_support.qq_view import strip_raw_cq_codes, strip_synthetic_media_labels

    mid = signed_message_id(entry.get('message_id')) or str(entry.get('message_id') or '').strip()
    header = format_external_display_header(
        record,
        message_id=mid,
        is_public=is_public,
        visible_source_groups=visible_source_groups,
        is_semi_public=is_semi_public,
    )
    raw_existing = str(
        entry['_external_orig_text'] if '_external_orig_text' in entry else (entry.get('text') or '')
    )
    orig_parts = [
        dict(p)
        for p in ((entry['_external_orig_parts'] if '_external_orig_parts' in entry else entry.get('parts')) or ())
        if isinstance(p, Mapping)
    ]
    cleaned_existing = strip_synthetic_media_labels(strip_raw_cq_codes(raw_existing)).strip()
    is_root = mid == record.root_mid

    if cleaned_existing:
        if cleaned_existing.startswith('[外部推送') or cleaned_existing.startswith('[系统推送'):
            injected = raw_existing
        else:
            injected = f'{header}\n{raw_existing.lstrip()}'
    else:
        part_specific = record.part_texts_by_mid.get(mid, '')
        body_text = ''
        if part_specific:
            body_text = part_specific
        elif (is_root or include_full_text_on_non_root) and record.full_text:
            body_text = record.full_text
        injected = f'{header}\n{body_text}' if body_text else header

    out = dict(entry)
    out['_external_display'] = True
    out['_external_delivery_id'] = record.delivery_id
    out['_external_root_mid'] = record.root_mid
    out['_external_orig_text'] = raw_existing
    out['_external_orig_parts'] = orig_parts
    out['text'] = injected

    raw_parts = [dict(p) for p in orig_parts]
    has_text_part = any(p.get('type') == 'text' and str(p.get('text') or '').strip() for p in raw_parts)
    if has_text_part:
        updated_parts: list[dict[str, Any]] = []
        prepended = False
        for p in raw_parts:
            if not prepended and p.get('type') == 'text' and str(p.get('text') or '').strip():
                ptxt = str(p.get('text') or '')
                if not ptxt.lstrip().startswith(('[外部推送', '[系统推送')):
                    p = {**p, 'text': f'{header}\n{ptxt.lstrip()}'}
                prepended = True
            updated_parts.append(p)
        out['parts'] = updated_parts
    elif raw_parts:
        out['parts'] = [{'type': 'text', 'text': injected, 'part_index': 0}, *raw_parts]
    else:
        out['parts'] = [{'type': 'text', 'text': injected, 'part_index': 1}]
    return out
