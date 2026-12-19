# Azimuthd in DeepSeek Harness

[简体中文](dsh-plugin.zh.md)

Use Node **>=24.9**, pnpm on PATH, and a DSH version matching
`>=0.2.2-rc.5 <0.3.0-0`. Install into your selected profile:

```sh
dsh plugin --profile tui add dsh-plugin-azimuthd
```

If npm is unavailable, stable releases from v0.4.0 onward include a plugin tarball on [GitHub Releases](https://github.com/iceglint/azimuthd/releases) and pass its absolute path to `dsh plugin --profile tui add`.

Install the Python CLI on the DSH host with `python -m pip install azimuthd` before applying
setup; the plugin calls `azimuthctl` on PATH. In the chosen profile, ask DSH to
preview setup. To apply, explicitly provide an absolute data directory and
request apply. Export `AZIMUTH_CONFIG` pointing to the generated config before
reopening DSH. Use `AZIMUTH_API_URL` or the plugin's `apiUrl` setting to select a
trusted API origin. Offline setup does not start the Core or contact a model.

| Tool | Behavior |
| --- | --- |
| `azimuth_status` | Reads CLI/configuration and reports availability separately from API health. |
| `azimuth_setup` | Previews by default; explicit apply runs init/doctor and verifies generated permissions. |
| `azimuth_control` | Reads packs, Dreaming plans/status and plugin catalog; accesses events using the authorized task/service lease. |

The optional in-process `enableTurnCritic` is off by default. It requests a
follow-up on an empty final response, not a fact check. Keep this host management
plugin out of untrusted DSH profiles; it does not register in Azimuthd public or
bridge contexts. See the [package README](../packages/dsh-plugin-azimuthd/README.md)
for settings, verification and uninstall.

## Plugin updates

The npm plugin is independently opt-in. In the chosen profile's
`cordis.patch.yml`, add to its plugin entry:

```yaml
- id: azimuthd
  config:
    autoUpdate: true
    autoUpdateScope: stable
    autoUpdateIntervalHours: 24
```

Use `autoUpdateProfile` only if the installed profile cannot be inferred.
The updater never modifies `desktop`, public/semi-public or managed task
sessions. It uses the local `dsh plugin` manager and an advisory `flock`;
changes take effect on next launch. The Python updater can also align an
installed profile with the Python release. Both respect the installation and
network kill switches described in the [quickstart](quickstart.md#package-updates).
`azimuth_status` and `azimuth_control` with `action: "update_status"` report
plugin/Core versions and drift without initiating installation.
