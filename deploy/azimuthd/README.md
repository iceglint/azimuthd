# Managed services on Linux

[简体中文](README.zh.md)

For a new installation, install the wheel in a virtualenv and initialize state:

```sh
python3 -m venv /opt/azimuthd
/opt/azimuthd/bin/python -m pip install 'azimuthd[qq]'
/opt/azimuthd/bin/azimuthctl init --data-dir /var/lib/azimuthd --platform qq --harness codex
```

Run installation and initialization as the account that owns the corresponding
directories. The examples use the dedicated service user/group `azimuthd`;
adapt the paths, user, credential files, and Harness PATH to your installation.
State and credentials must be private to the service user. Do not set
`checkout` for a wheel installation. The source-only router, activity, watchdog
and scheduler examples are optional and are not needed for a new wheel setup.

| Setup | Processes in startup order | Checkpoints |
| --- | --- | --- |
| Built-in QQ | OneBot bridge → `azimuth-qq-gateway` → `azimuthctl service` → `azimuthctl workers` → `azimuthctl qq-private` and/or `qq-public` | Gateway WS connected; Core and selected host `/health`; fresh `workers-health.json`; `!help` reply and confirmed receipt. [Complete QQ steps](../../docs/qq-adapter.md). |
| External QQ gateway | Existing gateway and the matching independent OneBot listener → service → workers → selected QQ hosts | Keep existing subscriptions and credentials; don't start the built-in gateway for those routes. |
| Slack | Configure Socket Mode and one route → `python -m azimuthd.surfaces.listener_cli slack --config …` → service → workers → `azimuthctl slack --config … --host-config …` | Listener connected, host and Core healthy, and `!help` in the configured channel. [Slack configuration](../standalone/README.md). |

Pass the same `--config /var/lib/azimuthd/config.json` to the Azimuthd
processes. The unit files are edits-first examples (strip the `.example`
suffix when installing); the foreground commands work without systemd. Where
updates are enabled, restart all processes running the old wheel after it is
replaced, or explicitly configure the full list of units in the update policy.
For a Git-managed deployment keep `checkout`, the matching source imports, and
its separate rollout mechanism; don't use pip auto-updates for that checkout.
