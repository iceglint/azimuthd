# Azimuthd for DeepSeek Harness

Connect a DSH profile to the independent Azimuthd control plane. The bundle provides setup and control tools, with optional native session integration. It does not run a daemon or install Python packages on import. [中文](README.zh.md)

## Install

Use Node ≥24.9, DSH 0.2.2-rc.5 or a compatible 0.2.x release, and pnpm on PATH. Select the profile you actually use:

```sh
dsh plugin --profile tui add dsh-plugin-azimuthd
```

If npm is unavailable, stable releases from v0.4.0 onward include a plugin tarball on [GitHub Releases](https://github.com/iceglint/azimuthd/releases) and pass its absolute path to `dsh plugin --profile tui add`.

Open that profile and ask **“Help me install Azimuthd and configure this workspace for DSH.”** In a profile with the DSH plugin manager enabled, you can also ask it to install the bundle by name first. The release ships plain ESM with no dependencies or install/build scripts. Compatibility is declared via `engines.dsh`; no version exemption is needed for rc.5.

## Tools

- **cortex_status**: reports CLI availability/version, health, configured platforms/workspaces, session management and doctor checks. Reads `CORTEX_CONFIG`; probes the versioned health/status routes and the standalone `/health` route. Service reachability and reported health are separate.
- **cortex_setup**: previews a Python ≥3.11 installation and initialization. Optional fields: `dataDir`, `workspace`, `platforms` (mock/slack/qq), `policyPacks`, `enableDreaming`, `apply`. When the CLI is missing, run the returned pip command in the intended Python environment. For a release candidate use its wheel, not an unrelated package from an index. With explicit `apply: true` and an absolute target directory, the plugin calls `azimuthctl init` without force and verifies the resulting files and doctor report. Set `CORTEX_CONFIG` to the returned config path before starting your next DSH session. Configure adapter credentials separately.
- **cortex_control**: `packs` lists packs or renders one by `id`; `dream_status` and `dream_plan` use the selected Dreaming config (plan requires a job `id`); `plugins_list` reads the local CLI catalog. `events_list` uses the current task lease; `events_publish` needs an authorized service identity and an `event` with `event_id`, `type`, `subject` and object `payload`. The plugin never retries an ambiguous publish or turns an API denial into a local database write.

## Settings and permission

In the selected profile’s `cordis.patch.yml`:

```yaml
- id: azimuthd
  config:
    apiUrl: http://127.0.0.1:18184
    enableTurnCritic: false
```

The URL is a trusted origin (configuration → `CORTEX_API_URL` → localhost). Event credentials come only from the host environment (`CORTEX_TASK_TOKEN` or `CORTEX_SERVICE_TOKEN`); use HTTPS for remote authenticated access. The CLI always runs on the DSH host, not the remote API host. Optional plugin configuration: `pluginsDir`, `controllerId`, `accessTier`, `pluginPolicy`, `dreamConfig`. For a standalone private terminal the catalog defaults to controller `dsh`, tier `private`, and the plugins directory beside the config. Set the actual registry policy and controller identity when using a managed deployment.

Tools follow the DSH host-access policy: outside danger-full-access they request one-call approval. Do not enable this host management bundle in untrusted profiles. It does not register in Azimuthd public/bridge environments. The optional critic requests one follow-up for an empty final reply; it does not judge factual truth. Unloading releases all registrations.

## Native session integration

To connect DSH sessions to a local Core Surface, configure the Surface in Core and enable it in the DSH profile:

```yaml
- id: azimuthd
  config:
    attachSurface: true
    attachMode: auto
    surfaceName: dsh-web
    injectContext: true
```

`attachSurface` defaults to `false`, `attachMode` defaults to `auto`, and `injectContext` defaults to `true`. Use `attachMode: manual` to attach individual sessions with `cortex_attach`. `cortex_detach` waits for the active native turn to end before releasing its writer lock. `surfaceTokenFile` can select the owner-only `0600` Surface credential file. The Surface API must be on loopback. Core must trust the configured Surface's owner principal for owner actions.

The plugin queries `/lock-path` and acquires the native writer lock before committing an attach. A failed contender leaves the current instance recoverable after lease expiry. Unconfirmed steering messages keep their stable IDs and are submitted atomically during reconciliation before task authority is restored. Terminal persistence failures remain pending and retry on heartbeat before Core settles the turn.

Attached sessions receive current Core prompt context at the first prompt assembly and preserve the DSH persona and documentation. The model can use `cortex_send`, `cortex_history`, `cortex_preferences` and `cortex_watch` with the current turn's authority. Core-retained history covers admitted inputs, settled replies and confirmed displays. Local-only history remains available through DSH. Use either `cortex_watch` or DSH's `dsh-tool-schedule` for a single reminder. Core disconnection leaves local DSH chat available while collaboration tools require renewed authority.

When Web is ready the plugin writes `dsh-web-<profile>.runtime.json` under `CORTEX_DATA_DIR` with mode `0600` and removes its own record on exit. The authenticated Web URL and browser cookie are personal owner credentials. Do not share them or include them in messages or logs. Configure Web with `printUrl: false` to keep the authenticated URL out of service logs. Public, semi-public and bridged environments do not mount the plugin.

## Release verification

From the package source, run `DSH_RUNTIME_ROOT=/path/to/dsh /path/to/dsh/node/bin/node --test` and `scripts/install-e2e.sh /path/to/dsh`. The latter creates a disposable profile, packs the bundle, installs the tarball, boots the real loader, executes a registry call, and cleans up. With the release CLI on PATH, run `node scripts/check-cli.mjs --with-onboarding` to exercise real initialization, diagnosis, catalogs and Dreaming against temporary data. To remove the installed bundle: `dsh plugin --profile tui remove dsh-plugin-azimuthd`.

## Automatic npm updates (optional)

Add `autoUpdate: true` under the existing `azimuthd` plugin's `config` in
`cordis.patch.yml`. The default is off. Optional keys:
`autoUpdateIntervalHours` (1–168, default 24), `autoUpdateScope`
(`stable`, `minor`, or `patch`), `autoUpdateProfile` (normally inferred),
and `npmRegistryUrl` (HTTP(S) origin). It calls `dsh plugin --profile <name> add`
with a pinned stable version and uses Linux `flock`; no active DSH session is
restarted. `desktop`, public/semi-public and managed tasks never auto-install.
Use `AZIMUTHD_NO_AUTO_UPDATE=1` to stop installs or `AZIMUTHD_NO_UPDATE_CHECK=1`
to stop registry checks. `cortex_status` and `cortex_control update_status`
show local, latest and drift information.
