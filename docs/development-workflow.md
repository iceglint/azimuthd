# Parallel development, central integration and deployment

`bin/azimuthd-surface-verify --output /path/to/evidence` runs the public and
affected IM/Surface regression tests, builds wheel/sdist, audits both and runs
the non-IM Surface end-to-end test against the installed wheel. `--stage`
selects `manifest`, `tests` or `package` for incremental verification. Supply
`--shared-tools` only when checking deployment-specific external integrations.

`scripts/release_audit.py` checks the public source import closure, including
relative and lazy imports, before accepting the exact source manifests.
After installing the candidate wheel into a fresh virtualenv, run
`python -I scripts/smoke_install.py --output /path/to/scratch` with that
virtualenv's Python. It checks installed module origins, first-run setup,
Mock chat, durable completion and confirmed receipts with official plugins
enabled and disabled. Use a scratch directory for its generated state.
Run `python -m pytest tests/core/test_router_policy.py
tests/contracts/test_live_policy_e2e.py` for model routing and live policy
consumer regressions. Run `python -m pytest tests/contracts tests/core` for the Core suite.

Development locations are trusted peers. Git is the source/version record; the
production runtime directory is not a development source of truth. Each change
uses a topic branch or separate worktree, preserving other threads' pending work.
Local deployment/integration and a formal GitHub Release are different outcomes:
a local rollout does not require creating an unrelated Release first.

`python scripts/smoke_upgrade.py --help` runs the isolated released-wheel upgrade
and backup recovery rehearsal. The scenarios, commands and recovery boundaries
are described in [upgrade-rehearsal.md](upgrade-rehearsal.md).

## Workspace script discovery

Optional `.cortex/capabilities.json` controls the workspace prompt card, not
execution permissions. Example:

```json
{"allow":["build","check.py","legacy"],"priority":["check.py"],"exclude":["legacy"],"max_items":12}
```

Use exact, case-sensitive filenames directly under `bin/`. Exclusion wins;
priority orders eligible entries before the usual workspace-prefix/name sort.
Omit `allow` for all eligible scripts, or use `[]` or a zero limit for none.
The default limit is 24. Hidden files, backups and subdirectories (including
`archive/`) are skipped. Invalid manifests log a warning and restore defaults.
The script list does not change document or SSH discovery.

## Developer handoff

Commit the verified change and hand the integration owner its Git repository and
commit ref, original task, and existing test results. Use the deployment's agreed
handoff channel or repository workflow. Do not copy logs into a new commit just
to accompany the handoff. The integrator should reuse accessible evidence and
fill any real verification gaps.

## Integration owner

Read original requirements and current applicable authority. Reuse evidence that
still applies to the submitted source, base, dependencies, environment and actual
acceptance criteria. Locate recoverable records, repair ordinary conflicts and
other independently decidable defects, and fill real verification gaps in place.
Do not routinely return submissions merely because evidence is absent/stale or
the defect originally belonged to a developer. Ask another thread or the owner
only for a concrete essential information gap, conflicting intent or new decision.

Integrate with the actual current runtime and other ready changes in the target
worktree, preserve unrelated live fixes, and verify the combined affected behavior.
Before the authorized rollout, pass the runtime base used for that verification
to `azimuthctl deploy --expected-base <commit>`. A changed base is integration work:
merge the increment and check affected behavior, rather than asking all developers
to prepare new complete deployment branches. Only switching operations need
serialization. Independent deployment targets do not share one global queue.

Keep blocked changes and their unresolved questions discoverable; continue ready,
separable work. Follow deployment through actual loaded-version and end-user
behavior checks. Display a result in the source thread without needlessly steering
a developer who has moved on. Delivery/consumption status is not runtime acceptance.

The deployment CLI can return while a peripheral unit is finishing its in-flight work. Queue post-checks preserve only the drains reported by that deployment;
unrelated unhealthy units still fail verification. Receipts list pending drains
explicitly instead of claiming that every unit has finished activating. Final
runtime acceptance checks all affected units without drain exemptions.

## GitHub PR and Release compatibility

A release is prepared from an approved mainline revision. Publishing a release
does not grant authority to deploy that revision or restart a service.

Local configuration, credentials, databases, environments and generated artifacts
do not belong in Git. Reuse the shared Python environment and single Git object
database; do not create code snapshots or copy complete source/test histories for
handoff. First-import evidence branches remain Git history, not deployment branches.

## Tool-only runtime updates

After checking the actual dependency impact, a change that only needs the formal
command files can use the deployment's checkout-only utility, if installed. It holds the same `deploy.lock`, then reuses
`Checkout.switch` and its locked base check, clean-tree check and recovery journal.
It does not restart services, reload routes, migrate selectors or retire workers.
Run the resulting formal command and verify the affected behavior after switching.
This is a caller-selected operation, not an authorization rule or an extension of
the meaning of `azimuthd.core.host.lifecycle.cli deploy --no-restart`, which also reloads routes and
checks idle workers. Use the normal deployment flow when service activation is needed.

## Export a public milestone

From a reviewed clean source checkout, run:

```sh
python scripts/release_audit.py
python scripts/export_public_snapshot.py --output ../public-first \
  --init-orphan-git --author-name 'Release maintainer' --author-email 'maintainer@your-domain.org'
python scripts/export_public_snapshot.py --output ../public-next \
  --parent-repo ../already-published-cortex --commit-message 'Release next version' \
  --author-name 'Release maintainer' --author-email 'maintainer@your-domain.org'
```

The first export creates a root commit. The second creates one commit on the
explicitly supplied **already published** `main`, without copying the
development repository's object store, refs, or remotes. Use
`AZIMUTH_RELEASE_AUTHOR_NAME` and `AZIMUTH_RELEASE_AUTHOR_EMAIL` to supply the
identity through the environment. Omit the Git mode to export files only.
An existing incremental snapshot can be checked with `--verify --parent-repo`
against a copy whose `main` is still at the expected parent commit.

## Host-provided diagnostics

Optional native context reconstruction uses a deployment-supplied JSONL history
projector (`context_rebuild.history_projector` or `AZIMUTH_HISTORY_PROJECTOR`).
Native evidence reconciliation uses the environment/deployment setting.
Without a projector, these operations report the missing dependency rather
than launching an unshipped executable. Continuation prompts refer to source
session, turn or entry identifiers instead of site-specific commands.
Scheduled document reporting accepts `document_entry` in its supplied deployment
configuration for recognizing the deployment's rollback command in summaries.

Execution unit names default to `cortex-session-`. Set
`AZIMUTH_SESSION_UNIT_PREFIX` to override the writer and
`AZIMUTH_LEGACY_SESSION_UNIT_PREFIXES` (comma-separated) to recognize existing
units during a migration.
