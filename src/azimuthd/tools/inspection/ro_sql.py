#!/usr/bin/env python3
"""Small, strictly read-only SQLite inspector. No project imports or recovery."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys


def connect(path):
    c = sqlite3.connect(Path(path).expanduser().resolve().as_uri() + '?mode=ro', uri=True)
    c.execute('PRAGMA query_only=ON')
    c.execute('PRAGMA busy_timeout=3000')
    install_read_authorizer(c)
    return c


def install_read_authorizer(c):
    # URI ro alone does not prevent ATTACH from creating another database.
    # Allow read/query operations only, including read-only PRAGMAs/functions.
    allowed = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION,
               sqlite3.SQLITE_RECURSIVE}
    read_pragmas = {'table_info', 'table_xinfo', 'index_info', 'index_xinfo',
                    'index_list', 'foreign_key_list', 'database_list', 'compile_options',
                    'page_count', 'page_size', 'freelist_count', 'query_only',
                    'busy_timeout', 'journal_mode', 'schema_version', 'user_version',
                    'integrity_check', 'quick_check'}

    def auth(action, arg1, arg2, db, origin):
        if action in allowed:
            if action == sqlite3.SQLITE_FUNCTION and (arg2 or '').lower() == 'load_extension':
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_PRAGMA and arg1 in read_pragmas:
            # Arguments to introspection PRAGMAs are table names, not setters.
            if arg2 is None or arg1 in {'table_info', 'table_xinfo', 'index_info',
                                       'index_xinfo', 'index_list', 'foreign_key_list',
                                       'integrity_check', 'quick_check'}:
                return sqlite3.SQLITE_OK
        return sqlite3.SQLITE_DENY
    c.set_authorizer(auth)


def translate_query(raw_sql: str | None, is_schema: bool) -> tuple[str, tuple, bool, bool]:
    """Translate dot-commands or raw SQL into (sql, params, force_limit_zero, force_full)."""
    if is_schema:
        return (
            "SELECT name,type,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY name",
            (),
            True,
            True,
        )
    if not raw_sql:
        return ("", (), False, False)

    s = raw_sql.strip()
    if s.startswith("."):
        parts = s.split(maxsplit=1)
        dot_cmd = parts[0].lower()
        arg = parts[1].strip().strip(";").strip("'\"") if len(parts) > 1 else ""
        if dot_cmd in (".tables", ".table"):
            if arg:
                pattern = arg if ("%" in arg or "_" in arg) else f"%{arg}%"
                return (
                    "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name LIKE ? ORDER BY name",
                    (pattern,),
                    False,
                    False,
                )
            return (
                "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
                (),
                False,
                False,
            )
        elif dot_cmd == ".schema":
            if arg:
                return (
                    "SELECT sql FROM sqlite_schema WHERE (name = ? OR tbl_name = ?) AND sql IS NOT NULL ORDER BY type DESC, name",
                    (arg, arg),
                    True,
                    True,
                )
            return (
                "SELECT name,type,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY name",
                (),
                True,
                True,
            )
        elif dot_cmd in (".indices", ".indexes"):
            if arg:
                return (
                    "SELECT name, sql FROM sqlite_schema WHERE type='index' AND tbl_name = ? AND sql IS NOT NULL ORDER BY name",
                    (arg,),
                    True,
                    True,
                )
            return (
                "SELECT tbl_name, name, sql FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL ORDER BY tbl_name, name",
                (),
                True,
                True,
            )
    return (s, (), False, False)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('database')
    p.add_argument('sql', nargs='?', help='one SQL statement or dot-command (.tables, .schema [table]); otherwise stdin')
    p.add_argument('--schema', action='store_true', help='inspect full sqlite_schema (defaults to --limit 0 --full)')
    p.add_argument('--json', action='store_true')
    p.add_argument('--limit', type=int, default=None, help='row limit (default 30, or 0 for --schema/.schema; 0 = no row limit)')
    p.add_argument('--max-chars', type=int, default=None, help='column char limit (default 400; --schema/.schema disables truncation unless set)')
    p.add_argument('--full', action='store_true', help='do not truncate columns; row limit unchanged')
    a = p.parse_args(argv)

    raw_query = a.sql
    if raw_query is None and not a.schema:
        if not sys.stdin.isatty():
            raw_query = sys.stdin.read()
        else:
            raw_query = ""

    sql, params, force_limit_zero, force_full = translate_query(raw_query, a.schema)
    if not sql:
        p.error('one SQL statement, dot-command (.tables, .schema), or --schema required')

    limit = (0 if (a.schema or force_limit_zero) else 30) if a.limit is None else a.limit
    full = a.full or force_full or ((a.schema or force_full) and a.max_chars is None)
    max_chars = 400 if a.max_chars is None and not force_full else a.max_chars
    if limit < 0 or (max_chars is not None and max_chars < 1):
        p.error('limit must be >=0 and max-chars >=1')
    try:
        with connect(a.database) as c:
            cur = c.execute(sql, params)
            names = [v[0] for v in cur.description or []]
            if not a.json:
                print('\t'.join(names))
            else:
                sys.stdout.write('[')
            i = 0
            for row in cur:
                if limit and i >= limit:
                    print(f'rows truncated at {limit}; use --limit 0', file=sys.stderr)
                    break
                values = []
                for v in row:
                    if isinstance(v, bytes):
                        v = f'<BLOB {len(v)} bytes>' if not full else v.hex()
                    if isinstance(v, str) and not full and len(v) > max_chars:
                        v = v[:max_chars] + f' [truncated {len(v)-max_chars} chars, use --full]'
                    values.append(v)
                if a.json:
                    if i:
                        sys.stdout.write(',')
                    sys.stdout.write(json.dumps(dict(zip(names, values)), ensure_ascii=False))
                else:
                    print('\t'.join(json.dumps(v, ensure_ascii=False) if isinstance(v, str) else str(v) for v in values))
                i += 1
            if a.json:
                print(']')
    except (sqlite3.Error, OSError, ValueError) as e:
        print(f'ro-sql: {e}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())


if __name__ == "__main__":
    raise SystemExit(main())
