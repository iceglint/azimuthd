"""Inspect structured files without dumping entire records."""
import argparse
from collections import deque
import csv
import json
import math
from pathlib import Path
import re
import sys

from azimuthd.tools.inspection.compact_output import add_output, emit, error, nonnegative


MISSING = object()
SAMPLE_EDGE = 128


def file_kind(path):
    ext = path.suffix.lower()
    if ext in (".jsonl", ".ndjson", ".log"):
        return "jsonl"
    if ext in (".csv", ".tsv"):
        return ext[1:]
    if ext == ".json":
        return "json"
    raise ValueError(f"unsupported format: {ext}; use .json, .jsonl, .ndjson, .csv, .tsv or JSONL .log")


def bad_constant(value):
    raise ValueError(f"not a JSON value: {value}")


def read_json(path):
    with path.open(encoding="utf-8-sig") as handle:
        return json.load(handle, parse_constant=bad_constant)


def json_lines(handle):
    for line, raw in enumerate(handle, 1):
        if raw.strip():
            try:
                yield json.loads(raw, parse_constant=bad_constant)
            except ValueError as exc:
                raise ValueError(f"invalid JSONL at L{line}: {exc}") from exc


def table_reader(handle, kind):
    # csv's default 128 KiB field limit is unrelated to the display budget.
    csv.field_size_limit(sys.maxsize)
    reader = csv.DictReader(handle, delimiter="\t" if kind == "tsv" else ",")
    fields = reader.fieldnames or []
    if len(fields) != len(set(fields)):
        raise ValueError("CSV/TSV contains duplicate column names")
    return reader, fields


def table_records(reader):
    for row in reader:
        if None in row:
            raise ValueError(f"too many columns at L{reader.line_num}")
        yield row


def records(path):
    kind = file_kind(path)
    if kind == "json":
        value = read_json(path)
        return iter(value if isinstance(value, list) else [value])
    return stream_records(path, kind)


def stream_records(path, kind):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        if kind == "jsonl":
            yield from json_lines(handle)
        else:
            reader, _ = table_reader(handle, kind)
            yield from table_records(reader)


def select_edges(source, head, tail):
    first, last, total = [], deque(maxlen=tail), 0
    for total, row in enumerate(source, 1):
        if total <= head:
            first.append(row)
        else:
            last.append(row)
    return first + list(last), total


def short(value):
    if isinstance(value, dict):
        return f"object({len(value)} keys)"
    if isinstance(value, list):
        return f"array({len(value)})"
    if isinstance(value, str):
        return value[:77] + "…" if len(value) > 78 else value
    return value


def typed(value):
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "str"
    if value is None:
        return "null"
    return "object" if isinstance(value, dict) else "array"


def field_path(parent, key):
    if key and not any(ch in key for ch in '.[]"'):
        return f"{parent}.{key}" if parent else key
    return f"{parent}[{json.dumps(key, ensure_ascii=False)}]"


def shape(samples, depth):
    fields = {}

    def walk(value, key, level, seen):
        row = fields.setdefault(key, {"path": key or "$", "types": set(), "present": 0,
                                     "sample": short(value)})
        row["types"].add(typed(value))
        if key not in seen:
            row["present"] += 1
            seen.add(key)
        if isinstance(value, list):
            size = len(value)
            row["min_length"] = min(size, row.get("min_length", size))
            row["max_length"] = max(size, row.get("max_length", size))
        if level >= depth:
            return
        if isinstance(value, dict):
            for child, item in value.items():
                walk(item, field_path(key, child), level+1, seen)
        elif isinstance(value, list):
            for item in value:
                walk(item, key + "[]", level+1, seen)

    for sample in samples:
        walk(sample, "", 0, set())
    rows = []
    for row in fields.values():
        row["types"] = sorted(row["types"])
        rows.append(row)
    return rows


def printable(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def schema(args):
    kind = file_kind(args.file)
    if kind in ("csv", "tsv"):
        with args.file.open(encoding="utf-8-sig", newline="") as handle:
            reader, fields = table_reader(handle, kind)
            rows = {key: {"column": key, "nonempty": 0, "sample": None} for key in fields}
            count = 0
            for count, record in enumerate(table_records(reader), 1):
                for k, value in record.items():
                    if value not in ("", None):
                        rows[k]["nonempty"] += 1
                        if rows[k]["sample"] is None:
                            rows[k]["sample"] = short(value)
        def render(r):
            pct = f"{r['nonempty']/count:.1%}" if count else "n/a"
            return f"{r['column']} | nonempty {r['nonempty']}/{count} ({pct}) | {printable(r['sample'])}"
        emit(list(rows.values()), args, header=f"{kind.upper()}: {count} rows, {len(fields)} columns",
             render=render)
    else:
        if kind == "json":
            samples, total = [read_json(args.file)], 1
            header = "JSON key tree"
        else:
            samples, total = select_edges(records(args.file), SAMPLE_EDGE, SAMPLE_EDGE)
            header = f"JSONL: {total} records, {len(samples)} sampled (head/tail); presence per sampled record"

        def render(r):
            lengths = ""
            if "min_length" in r:
                lo, hi = r["min_length"], r["max_length"]
                lengths = f" length={lo}" if lo == hi else f" length={lo}..{hi}"
            presence = f" present={r['present']}/{len(samples)}" if kind == "jsonl" else ""
            return f"{r['path']} | {'/'.join(r['types'])}{lengths}{presence} | {printable(r['sample'])}"
        emit(shape(samples, args.depth), args, header=header, render=render)


PART = re.compile(r'([^.[\]"]+)|\[(\d+|"(?:[^"\\]|\\.)*")\]')


def key_path(text):
    if text == "$":
        return ()
    pos = 0
    parts = []
    while pos < len(text):
        if text[pos] == "." and parts:
            pos += 1
            expect_key = True
        else:
            expect_key = not parts and not text.startswith("[")  # root key or bracket
        match = PART.match(text, pos)
        if not match or (expect_key and match[1] is None) or (
                parts and not expect_key and match[1] is not None):
            raise ValueError(f"invalid key path {text!r}")
        parts.append(match[1] if match[1] is not None else json.loads(match[2]))
        pos = match.end()
    if not parts:
        raise ValueError("empty key path")
    return tuple(parts)


def get(value, path):
    for part in path:
        if isinstance(part, int) and isinstance(value, list) and part < len(value):
            value = value[part]
        elif isinstance(part, str) and isinstance(value, dict) and part in value:
            value = value[part]
        else:
            return MISSING
    return value


def number(value):
    return type(value) in (int, float)


def equal(a, b):
    if type(a) is type(b) or number(a) and number(b):
        return a == b
    return False


def pick(args):
    kind = file_kind(args.file)
    compiled = [(key, key_path(key)) for key in args.key_paths]
    conditions = []
    for expr in args.where:
        name, sep, literal = expr.partition("=")
        if not sep:
            raise ValueError("--where expects k=v")
        # Tabular values have no declared type; preserve exact cell strings.
        expected = literal
        if kind not in ("csv", "tsv"):
            try:
                expected = json.loads(literal, parse_constant=bad_constant)
            except ValueError:
                pass
        conditions.append((key_path(name), expected))

    def project(record):
        if not all(equal(get(record, path), expected) for path, expected in conditions):
            return
        values, missing = {}, []
        for key, path in compiled:
            result = get(record, path)
            if result is MISSING:
                missing.append(key)
            else:
                values[key] = result
        yield {"values": values, "missing": missing}

    if kind == "json" and not (args.head is not None or args.tail is not None or conditions):
        source = [read_json(args.file)]
    else:
        source = records(args.file)
    projected = (row for record in source for row in project(record))
    if args.head is not None or args.tail is not None:
        rows, total = select_edges(projected, args.head or 0, args.tail or 0)
        header = f"{total} matched records, {len(rows)} selected"
    else:
        # Count the stream but retain no rows that physically cannot fit a bounded view.
        rows = []
        total = 0
        for total, row in enumerate(projected, 1):
            if not args.max_bytes or len(rows) < args.max_bytes:
                rows.append(row)
        header = f"{total} matched records"
    emit(rows, args, total=total if args.head is None and args.tail is None else None,
         header=header, render=lambda r: " | ".join(
             [f"{k}={printable(v)}" for k, v in r["values"].items()] +
             [f"{k}=<missing>" for k in r["missing"]]))


def changes(a, b, key, eps):
    if a is MISSING and b is MISSING:
        return
    if (a is MISSING or isinstance(a, dict)) and (b is MISSING or isinstance(b, dict)):
        left = {} if a is MISSING else a
        right = {} if b is MISSING else b
        if left or right:
            for k in sorted(left.keys() | right.keys()):
                yield from changes(left.get(k, MISSING), right.get(k, MISSING), field_path(key, k), eps)
            return
    if (a is MISSING or isinstance(a, list)) and (b is MISSING or isinstance(b, list)):
        left = [] if a is MISSING else a
        right = [] if b is MISSING else b
        if left or right:
            for i in range(max(len(left), len(right))):
                yield from changes(left[i] if i < len(left) else MISSING,
                                   right[i] if i < len(right) else MISSING, f"{key}[{i}]", eps)
            return
    delta = None
    if number(a) and number(b):
        if a == b:
            return
        try:
            delta = b - a
        except OverflowError:
            from decimal import Decimal
            delta = str(Decimal(b) - Decimal(a))
        if isinstance(delta, float) and not math.isfinite(delta):
            from decimal import Decimal
            delta = str(Decimal(b) - Decimal(a))
        if not isinstance(delta, str) and abs(delta) <= eps:
            return
    elif equal(a, b):
        return
    yield {"key": key or "$", "a": None if a is MISSING else a,
           "b": None if b is MISSING else b, "delta": delta,
           "missing": [side for side, value in (("a", a), ("b", b)) if value is MISSING]}


def diff(args):
    a, b = read_json(args.file_a), read_json(args.file_b)
    roots = [("", a, b)] if args.keys is None else [
        (key, get(a, path), get(b, path))
        for key in args.keys.split(",") if (path := key_path(key)) is not None]
    rows, total = [], 0
    for key, left, right in roots:
        for row in changes(left, right, key, args.eps):
            total += 1
            if not args.max_bytes or len(rows) < args.max_bytes:
                rows.append(row)

    def render(r):
        def cell(side):
            return "<missing>" if side in r["missing"] else printable(r[side])
        return f"{r['key']} | {cell('a')} | {cell('b')} | {r['delta'] if r['delta'] is not None else '—'}"
    emit(rows, args, total=total, header=f"{total} differences (epsilon={args.eps})\nkey | A | B | delta",
         render=render)


def epsilon(text):
    result = float(text)
    if not math.isfinite(result) or result < 0:
        raise argparse.ArgumentTypeError("epsilon must be finite and nonnegative")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="verb", required=True)
    shape_parser = sub.add_parser("schema")
    shape_parser.add_argument("file", type=Path)
    shape_parser.add_argument("--depth", type=nonnegative, default=4)
    select = sub.add_parser("pick")
    select.add_argument("file", type=Path)
    select.add_argument("key_paths", nargs="+")
    select.add_argument("--head", type=nonnegative)
    select.add_argument("--tail", type=nonnegative)
    select.add_argument("--where", action="append", default=[])
    compare = sub.add_parser("diff")
    compare.add_argument("file_a", type=Path)
    compare.add_argument("file_b", type=Path)
    compare.add_argument("--keys")
    compare.add_argument("--eps", type=epsilon, default=1e-6)
    for command in (shape_parser, select, compare):
        add_output(command)
    args = parser.parse_args()
    try:
        return {"schema": schema, "pick": pick, "diff": diff}[args.verb](args)
    except (OSError, ValueError, csv.Error, RecursionError) as exc:
        return error(args, exc)


if __name__ == "__main__":
    raise SystemExit(main())
