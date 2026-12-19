#!/usr/bin/env python3
"""Validate which Markdown blocks may become runtime instructions.

The validator deliberately reasons over explicit records and document structure.
It does not classify prose by looking for words such as "not" or "never".
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path, PurePosixPath
import re
from typing import Any


SCHEMA_VERSION = 1
CARRIER_CLASSES = frozenset(
    {
        "workspace_always_on",
        "skill_routed",
        "controller_stable",
        "trusted_task_context",
        "status_on_demand",
        "record_only",
    }
)
REQUIRED_RECORD_TEXT = (
    "situation",
    "consumer",
    "required_behavior",
    "omission_consequence",
    "scope",
    "authority_effect",
    "narrower_carrier_insufficient",
)
REQUIRED_NEGATIVE_GUARD_TEXT = (
    "trigger",
    "prohibited_action",
    "recurring_consequence",
)
HEADING_PATTERN = re.compile(r"(?m)^(#{1,6})[ \t]+(.+?)[ \t]*#*[ \t]*$")


class AdmissionError(ValueError):
    """A standing-instruction candidate failed semantic admission."""


def _object(value: Any, field: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise AdmissionError(f"{field} must be an object")
    return value


def _nonempty(value: Any, field: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise AdmissionError(f"{field} must be a non-empty string")
    if any(character in text for character in "\r\n\0"):
        raise AdmissionError(f"{field} contains a control character")
    return text


def _relative(value: Any, field: str) -> Path:
    text = _nonempty(value, field)
    pure = PurePosixPath(text)
    if pure.is_absolute() or not pure.parts or ".." in pure.parts:
        raise AdmissionError(f"{field} must be a safe relative path")
    return Path(*pure.parts)


def _inside(root: Path, relative: Path) -> Path:
    root = root.resolve()
    candidate = (root / relative).resolve()
    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise AdmissionError(f"document escapes source root: {relative}") from exc
    return candidate


def _headings(text: str) -> list[tuple[int, str]]:
    return [
        (len(match.group(1)), match.group(2).strip())
        for match in HEADING_PATTERN.finditer(text)
    ]


def _parse_time(value: Any, field: str) -> datetime:
    text = _nonempty(value, field)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise AdmissionError(f"{field} must be ISO-8601") from exc
    if parsed.tzinfo is None:
        raise AdmissionError(f"{field} must include a timezone")
    return parsed.astimezone(timezone.utc)


def _validate_lifetime(
    value: Any,
    *,
    field: str,
    now: datetime,
) -> None:
    lifetime = _object(value, field)
    kind = _nonempty(lifetime.get("kind"), f"{field}.kind")
    _nonempty(lifetime.get("invalidation"), f"{field}.invalidation")
    if kind == "until_invalidated":
        if "expires_at" in lifetime:
            raise AdmissionError(f"{field}.expires_at is invalid for {kind}")
        return
    if kind != "expires_at":
        raise AdmissionError(f"{field}.kind is unsupported: {kind}")
    expires = _parse_time(lifetime.get("expires_at"), f"{field}.expires_at")
    if expires <= now:
        raise AdmissionError(f"{field} is expired")


def _validate_negative_guard(value: Any, field: str) -> None:
    guard = _object(value, field)
    for name in REQUIRED_NEGATIVE_GUARD_TEXT:
        _nonempty(guard.get(name), f"{field}.{name}")
    if guard.get("positive_equivalent_insufficient") is not True:
        raise AdmissionError(
            f"{field}.positive_equivalent_insufficient must be true"
        )


def _validate_selector(
    selector_value: Any,
    *,
    field: str,
    headings: list[tuple[int, str]],
) -> tuple[str, int | None, str | None]:
    selector = _object(selector_value, field)
    kind = _nonempty(selector.get("kind"), f"{field}.kind")
    if kind in {"whole_file", "preamble"}:
        unsupported = set(selector).difference({"kind"})
        if unsupported:
            raise AdmissionError(f"{field} has unsupported fields: {sorted(unsupported)}")
        return kind, None, None
    if kind != "heading":
        raise AdmissionError(f"{field}.kind is unsupported: {kind}")
    try:
        level = int(selector.get("level"))
    except (TypeError, ValueError) as exc:
        raise AdmissionError(f"{field}.level must be an integer") from exc
    if not 1 <= level <= 6:
        raise AdmissionError(f"{field}.level is invalid")
    value = _nonempty(selector.get("value"), f"{field}.value")
    if headings.count((level, value)) != 1:
        raise AdmissionError(
            f"{field} must select exactly one heading: level={level} value={value!r}"
        )
    return kind, level, value


def validate_manifest(
    source_root: Path,
    manifest: dict[str, Any],
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Validate one owner manifest and every governed document it names."""

    if manifest.get("schema_version") != SCHEMA_VERSION:
        raise AdmissionError(
            f"manifest.schema_version must be {SCHEMA_VERSION}"
        )
    raw_classes = manifest.get("carrier_classes")
    if not isinstance(raw_classes, list) or set(raw_classes) != CARRIER_CLASSES:
        raise AdmissionError("manifest.carrier_classes must match the closed contract")
    if len(raw_classes) != len(CARRIER_CLASSES):
        raise AdmissionError("manifest.carrier_classes contains duplicates")
    owner = _nonempty(manifest.get("owner"), "manifest.owner")
    raw_documents = manifest.get("documents")
    if not isinstance(raw_documents, list) or not raw_documents:
        raise AdmissionError("manifest.documents must be a non-empty list")

    effective_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    seen_documents: set[str] = set()
    seen_records: set[str] = set()
    carrier_counts: Counter[str] = Counter()
    record_count = 0

    for document_index, raw_document in enumerate(raw_documents):
        document_field = f"manifest.documents[{document_index}]"
        document = _object(raw_document, document_field)
        relative = _relative(document.get("path"), f"{document_field}.path")
        relative_text = relative.as_posix()
        if relative_text in seen_documents:
            raise AdmissionError(f"duplicate governed document: {relative_text}")
        seen_documents.add(relative_text)
        path = _inside(source_root, relative)
        if not path.is_file():
            raise AdmissionError(f"governed document is missing: {relative_text}")
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            raise AdmissionError(f"cannot read governed document {relative_text}: {exc}") from exc
        headings = _headings(text)

        raw_allowed = document.get("allowed_carriers")
        if not isinstance(raw_allowed, list) or not raw_allowed:
            raise AdmissionError(f"{document_field}.allowed_carriers must be a list")
        allowed = set(raw_allowed)
        if not allowed <= CARRIER_CLASSES or "record_only" in allowed:
            raise AdmissionError(f"{document_field}.allowed_carriers is invalid")

        raw_records = document.get("records")
        if not isinstance(raw_records, list) or not raw_records:
            raise AdmissionError(f"{document_field}.records must be a non-empty list")
        selector_keys: list[tuple[str, int | None, str | None]] = []
        for record_index, raw_record in enumerate(raw_records):
            field = f"{document_field}.records[{record_index}]"
            record = _object(raw_record, field)
            record_id = _nonempty(record.get("id"), f"{field}.id")
            if not re.fullmatch(r"[A-Z][A-Z0-9-]{2,63}", record_id):
                raise AdmissionError(f"{field}.id has an invalid format")
            if record_id in seen_records:
                raise AdmissionError(f"duplicate admission record ID: {record_id}")
            seen_records.add(record_id)
            if record.get("status") != "active":
                raise AdmissionError(f"{record_id}: standing record must be active")
            carrier = _nonempty(record.get("carrier"), f"{field}.carrier")
            if carrier == "record_only":
                raise AdmissionError(f"{record_id}: record_only cannot target a standing document")
            if carrier not in allowed:
                raise AdmissionError(
                    f"{record_id}: carrier {carrier!r} is not allowed for {relative_text}"
                )
            source_refs = record.get("source_refs")
            if not isinstance(source_refs, list) or not source_refs:
                raise AdmissionError(f"{record_id}: source_refs must be a non-empty list")
            for source_index, source_ref in enumerate(source_refs):
                _nonempty(source_ref, f"{field}.source_refs[{source_index}]")
            for name in REQUIRED_RECORD_TEXT:
                _nonempty(record.get(name), f"{field}.{name}")
            _validate_lifetime(
                record.get("lifetime"), field=f"{field}.lifetime", now=effective_now
            )
            requires_negative_guard = record.get("requires_negative_guard", False)
            if not isinstance(requires_negative_guard, bool):
                raise AdmissionError(
                    f"{record_id}: requires_negative_guard must be a boolean"
                )
            if requires_negative_guard and "negative_guard" not in record:
                raise AdmissionError(f"{record_id}: requires negative_guard")
            if "negative_guard" in record:
                _validate_negative_guard(
                    record["negative_guard"], f"{field}.negative_guard"
                )
            selector_keys.append(
                _validate_selector(
                    record.get("selector"), field=f"{field}.selector", headings=headings
                )
            )
            carrier_counts[carrier] += 1
            record_count += 1

        if len(set(selector_keys)) != len(selector_keys):
            raise AdmissionError(f"{relative_text}: duplicate block selector")
        whole_file = [key for key in selector_keys if key[0] == "whole_file"]
        if whole_file and len(selector_keys) != 1:
            raise AdmissionError(
                f"{relative_text}: whole_file cannot be combined with other selectors"
            )
        complete_level = document.get("complete_heading_level")
        if complete_level is not None:
            try:
                level = int(complete_level)
            except (TypeError, ValueError) as exc:
                raise AdmissionError(
                    f"{document_field}.complete_heading_level must be an integer"
                ) from exc
            actual = [value for item_level, value in headings if item_level == level]
            registered = [
                value
                for kind, item_level, value in selector_keys
                if kind == "heading" and item_level == level
            ]
            if actual != registered:
                raise AdmissionError(
                    f"{relative_text}: incomplete heading coverage; "
                    f"actual={actual}, registered={registered}"
                )
        requires_preamble = document.get("require_preamble_record", False)
        has_preamble = any(key[0] == "preamble" for key in selector_keys)
        if requires_preamble is not True and requires_preamble is not False:
            raise AdmissionError(f"{document_field}.require_preamble_record must be boolean")
        if requires_preamble != has_preamble:
            raise AdmissionError(
                f"{relative_text}: preamble admission mismatch; "
                f"required={requires_preamble} registered={has_preamble}"
            )

    return {
        "status": "valid",
        "schema_version": SCHEMA_VERSION,
        "owner": owner,
        "documents": len(seen_documents),
        "records": record_count,
        "by_carrier": dict(sorted(carrier_counts.items())),
    }


def validate_manifest_path(
    source_root: Path,
    manifest_path: Path,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise AdmissionError(f"cannot read admission manifest {manifest_path}: {exc}") from exc
    if not isinstance(manifest, dict):
        raise AdmissionError("admission manifest root must be an object")
    return validate_manifest(source_root, manifest, now=now)
