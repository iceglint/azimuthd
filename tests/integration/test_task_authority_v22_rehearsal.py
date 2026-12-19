"""Opt-in rehearsal against a read-only v21 source and a disposable WAL copy."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile

from azimuthd.core.host.composition.ledger import Store


def rehearse(source, scratch, routes=None, host_config=None):
    with tempfile.TemporaryDirectory(prefix="authority-v22-", dir=scratch) as tmp:
        copy = Path(tmp) / "candidate.db"
        subprocess.run(
            ["sqlite3", "-batch", "-bail", "-readonly", str(source.resolve(strict=True)),
             ".timeout 10000", "BEGIN; SELECT 1 FROM cortex_schema LIMIT 1;",
             ".backup candidate.db", "ROLLBACK;"], cwd=tmp, check=True, stdout=subprocess.DEVNULL,
        )
        with closing(sqlite3.connect(copy.as_uri() + "?mode=ro", uri=True)) as before:
            before.execute("BEGIN")
            versions = set(before.execute("SELECT version FROM cortex_schema"))
            assert max(versions) == (21,), versions
            with closing(Store(copy)) as candidate:
                after = candidate.db
                after.row_factory = None
                additions = {(version,) for version in range(22, candidate.schema_version + 1)}
                assert set(after.execute("SELECT version FROM cortex_schema")) == versions | additions
                preserved = 0
                table_rows = before.execute("""SELECT name FROM sqlite_schema
                    WHERE type='table' AND name NOT LIKE 'sqlite_%'
                      AND name <> 'cortex_schema' ORDER BY name""").fetchall()
                for (table,) in table_rows:
                    ident = '"' + table.replace('"', '""') + '"'
                    primary = sorted((r[5], r[1]) for r in before.execute(f'PRAGMA table_info({ident})') if r[5])
                    order = ','.join('"' + k.replace('"', '""') + '"' for _, k in primary) or 'rowid'
                    columns = ','.join('"' + r[1].replace('"', '""') + '"' for r in before.execute(f'PRAGMA table_info({ident})'))
                    left, right = (db.execute(f'SELECT {columns} FROM {ident} ORDER BY {order}') for db in (before, after))
                    count = 0
                    while True:
                        page = left.fetchmany(64)
                        assert page == right.fetchmany(64), table
                        count += len(page)
                        if not page:
                            break
                    preserved += count
                    print(f"{table}: {count} rows preserved", flush=True)
                print(f"all preexisting business tables: {len(table_rows)} tables, {preserved} rows", flush=True)
                triggers = "SELECT name,sql FROM sqlite_schema WHERE type='trigger' ORDER BY name"
                old, new = (dict(db.execute(triggers)) for db in (before, after))
                assert old == new
                assert len(after.execute('PRAGMA table_info(event_runs)').fetchall()) == 5
                assert not after.execute('SELECT 1 FROM event_run_progress').fetchone()
                assert after.execute("PRAGMA integrity_check").fetchone() == ("ok",)
                # No new constraint failures even when the archival source
                # already contains orphans in old tables.
                assert set(after.execute("PRAGMA foreign_key_check")) == set(before.execute("PRAGMA foreign_key_check"))
                for table in ("turn_task_authority", "subscription_task_authority", "wakeup_task_authority"):
                    print(f"{table}: {after.execute(f'SELECT count(*) FROM {table}').fetchone()[0]} references imported")
                c2c = after.execute("SELECT count(*) FROM task_authority WHERE task_id LIKE 'v21:delivery:%'").fetchone()[0]
                print(f"pending/queued C2C: {c2c} references imported", flush=True)
                promoted = after.execute("""SELECT count(*) FROM task_authority
                    WHERE origin_actor <> 'owner' AND origin_actor NOT LIKE 'service:%'""").fetchone()[0]
                assert promoted == 0
                if routes:
                    from azimuthd.core.authority.model import FieldPolicy
                    from azimuthd.core.policy.routes.routes import validate_routes_payload
                    root = json.loads(host_config.read_bytes()) if host_config else {}
                    document = validate_routes_payload(json.loads(routes.read_bytes()), root=root)
                    settings = {**root.get("authority_policy", {}), **document.get("authority_policy", {})}
                    columns = ("caller_service", "status", "scope")
                    humans = [dict(zip(columns, row)) for row in before.execute(
                        """SELECT caller_service,status,scope FROM standing_grants
                           WHERE caller_service IS NULL AND status='active'""")]
                    baseline = FieldPolicy.from_runtime_config(document, settings)
                    migrated = FieldPolicy.from_runtime_config(document, settings, humans)
                    added = sum(baseline.rules.get(pair) != level for pair, level in migrated.rules.items())
                    print(f"compiled_fields={len(migrated.fields)} human_records={len(humans)} imported_assignments={added}")
                    if humans:
                        assert added > 0, "legacy human assignments were not translated"
        with closing(Store(copy)) as reopened:
            assert reopened._has_schema_version(22)
            assert reopened._has_schema_version(reopened.schema_version)
    assert not Path(tmp).exists()
    print(f"21 -> {reopened.schema_version}, reopen and temporary copy cleanup verified", flush=True)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--core", required=True, type=Path)
    parser.add_argument("--scratch", required=True, type=Path)
    parser.add_argument("--routes", type=Path)
    parser.add_argument("--host-config", type=Path)
    options = parser.parse_args()
    rehearse(options.core, options.scratch, options.routes, options.host_config)
