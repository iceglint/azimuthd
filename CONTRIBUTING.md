# Contributing to Azimuthd

Open an issue for notable behavioral, deployment or API changes. Keep a patch
focused and describe the affected input, execution and delivery behavior.
Discuss behavior changes before redesigning an adapter or a persisted contract.
Never attach tokens or unredacted platform traces.

```sh
python -m pip install -e '.[dev,all]'
python scripts/release_audit.py
pytest
```

Core must not import Slack or QQ, and adapters must not import each other.
Keep native credentials in service-owned files. Preserve durable input ownership
and confirmed delivery semantics; use the existing Inbox/Outbox contracts.
Include a test for affected behavior and describe how you verified the actual
user-visible result.

To reproduce the public CI build as a contributor, commit your changes locally
and export that ref to a fresh sibling directory. This does not create a release
commit or require a release author identity:

```sh
python scripts/export_public_snapshot.py --output ../cortex-public --ref HEAD --verify
cd ../cortex-public
python scripts/release_audit.py
pytest
python -m build --wheel
```

Public CI tests the curated exported source, not workstation fixtures. The
exporter always checks all exported source files against the release leak list,
and rejects symlinks. Never push the internal development branch history.


For maintainers creating a release repository, add `--init-orphan-git` (or use
`--parent-repo` and `--commit-message` for an incremental release). Supply the
release author name and a project-controlled address via `--author-name` and
`--author-email`, or `CORTEX_RELEASE_AUTHOR_NAME` and `CORTEX_RELEASE_AUTHOR_EMAIL`.
A personal address is not required. `--allow-dirty` is only for local inspection;
it cannot create a release commit or tarball.
