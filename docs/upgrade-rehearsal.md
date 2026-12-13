# Upgrade and backup recovery rehearsal

Run the released `azimuthd==0.7.0` wheel against a candidate source checkout or
wheel. The rehearsal uses synthetic sessions, the deterministic Mock harness,
real local Worker processes, and a local recording transport. It creates a fresh
directory and installs each wheel there with `pip --target --no-deps`, reusing
the calling interpreter's dependencies.

```sh
python -m pip download --no-deps --dest ./upgrade-wheels azimuthd==0.7.0
python scripts/smoke_upgrade.py \
  --old-wheel ./upgrade-wheels/azimuthd-0.7.0-py3-none-any.whl \
  --current-wheel ./dist/azimuthd-0.7.0-py3-none-any.whl \
  --output ./upgrade-evidence
```

Use `--current-source /path/to/checkout` for a source rehearsal. Each run needs a
fresh output directory. Installed-wheel runs check the import paths of the CLI,
recovery process, and actual Workers so every loaded Cortex module belongs to
the selected installation. This also works while both artifacts still have the
same package version during release preparation.

## Covered behavior

- Native `init` and `chat --once` in the released package create the old Schema
  13 database and a confirmed output. A candidate `chat` produces another
  confirmed result after recovery.
- Upgrade preserves the stored sessions, input IDs and order, turn ownership,
  native/model/home bindings, task leases, staged results, and partial receipts.
  Reopening checks that migration is idempotent. SQLite integrity and foreign
  keys are checked after migration.
- A paused old Worker stays on its original PID and active request while the
  candidate opens the database and reconnects. Releasing it lets the real Mock
  turn stage a result. The current output processor commits and delivers it.
- Queued inputs and inputs proven never submitted reach completed output.
  Consumed input whose execution owner has exited retains its original turn and
  `worker_lost` diagnostic. Later queued input can execute.
- A three-part output contains one confirmed part, one native write awaiting
  readback, and one unsent part. Unavailable readback preserves the native ID and
  read-only recovery state. Once readback succeeds, only the unsent part is
  written. Reusing the original request key returns the same delivery.
- The updater's SQLite backup entry takes the pre-upgrade checkpoint. Restoring
  it into a separate database is readable by 0.7.0 and upgrades again with the
  candidate. The external transport ledger keeps all messages already written
  during the earlier run.

## Recovery boundaries

The live-worker case preserves an execution process that remains alive across a
Core upgrade. When that process has exited and native consumption is uncertain,
the original input remains `unknown` with a diagnostic locator. Recovery leaves
the decision to repeat a potentially side-effecting command with its owner.

A database backup describes the state at its checkpoint. Restoring an old
checkpoint also restores its pending queue. Tasks completed after the checkpoint
can execute again, with newly allocated turns and delivery IDs. The evidence
records existing messages separately from writes made during recovery, with
business replies and exception notices classified by their delivery request and
source turn. Normal upgrades require exactly one reply for each expected Mock
body. Restore checks require settled inputs and a visible business result in the
existing or new messages. Zero new business writes after safe deduplication is
accepted. Repeated bodies across a backup rewind are reported as observations.
The checks reject multiple replies for one Mock turn, multiple new copies of an
expected body, and multiple new exception notices for one turn.

Existing delivery IDs in the backup retain their reconciliation identity, so the three-part output is
read back without duplicate native writes. An arbitrary database rewind cannot
recover newer completion records from the external messages alone.

Automatic package updates wait for active turns and sends to finish before
installing. This rehearsal additionally probes opening an old database while an
old Worker remains alive. Command-level checkpointing depends on the executing
application's own persistence mechanism.

## Evidence

`result.json` identifies the artifacts and whole-run duration. `seed.json`
contains the original custody snapshot and decoded session bindings.
`upgrade-result.json` and `restored-result.json` contain final input/output
records, native write counts, diagnostics, and recovery duration. Both include
`existing_native_outputs` and `new_native_outputs`, annotated with delivery
and source-turn identity. `native_write_counts` separates business replies,
exception notices, and partial-output parts for existing, new, and total writes.
`business_body_counts` records the corresponding existing/new/total counts for
each expected body. The upgrade evidence also records the original and reattached
Worker PID and authenticated hello.
`worker-*.json` records each real Worker's module origins. `cli.jsonl` retains
the native init/chat results and receipts. Stage failures remain in `seed.log`,
`upgrade.log`, or `restore.log`.

The transport and model in this rehearsal are local synthetic components.
Platform-specific send/readback behavior is covered by the corresponding
adapter tests and authorized integration checks.
