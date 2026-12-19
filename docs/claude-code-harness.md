# Claude Code harness

[简体中文](claude-code-harness.zh.md)

On Linux, install Claude Code and make `claude` available on PATH (or
set `AZIMUTH_CLAUDE_EXECUTABLE` or `harnesses.claude.executable`). Then run:

```sh
azimuthctl init --harness claude --platform cli --data-dir ./azimuth-claude
azimuthctl doctor --config ./azimuth-claude/config.json
azimuthctl chat --config ./azimuth-claude/config.json --once 'Hello'
```

For Anthropic, log in with `claude auth login` as the service user or
provide `ANTHROPIC_API_KEY` in the service environment. A private dotenv
file referenced by `api_key_file` is also supported; `api_key_env` names
its entry (or the environment variable when no file is set). Keep the
credential itself out of Azimuthd JSON configuration. Doctor checks the
executable and local authentication configuration; it doesn't test a model
request or account balance.
Before starting a turn without an API credential, Azimuthd checks that a Linux
native login file exists and asks Claude Code for its local auth status. It
never reads or copies the native credential.

For DeepSeek, set the following fields within the generated config:

```json
{
  "harnesses": {
    "claude": {
      "base_url": "https://api.deepseek.com/anthropic",
      "api_key_env": "DEEPSEEK_API_KEY",
      "model": "deepseek-flash",
      "small_fast_model": "deepseek-flash",
      "effort": "low",
      "no_proxy": true,
      "sandbox": "workspace-write"
    }
  }
}
```

Provide the named variable in the service environment or add an
`api_key_file` path. Custom endpoints default to bearer authentication;
set `auth_type: "api_key"` for an endpoint that expects `x-api-key`.
`no_proxy: true` adds only the selected endpoint host to the proxy
exclusions. A new custom endpoint does not inherit an ambient Anthropic
key unless the ambient endpoint matches. Conversely, an explicitly selected
credential without a route endpoint uses Anthropic, not an ambient custom URL. See [DeepSeek's integration
guide](https://api-docs.deepseek.com/quick_start/agent_integrations/claude_code/)
and [Claude Code CLI options](https://code.claude.com/docs/en/cli-reference).

Claude Code runs in the selected workspace and stores native history in
its standard state directory (override with `environment.CLAUDE_CONFIG_DIR`).
Keep that directory and the workspace path stable across resumes.
The adapter uses `stream-json`; CLI initialization does not acknowledge
input. When a provider response starts or succeeds, Core records input
consumption and the native ID. An explicit missing-conversation error
before provider activity triggers one fresh attempt with a rebuild notice.
A correction accepted during execution is submitted in the same native
session after the active request returns; it does not undo tool effects.

| Azimuthd sandbox setting | Claude behavior |
| --- | --- |
| `danger-full-access` (default for trusted private workspaces) | Claude permission bypass by default; set `permission_mode` to tighten it. Mounts host-provided workspace and task MCP servers using a temporary strict MCP configuration. |
| `workspace-write` | Claude's `acceptEdits` with file tools; no shell, subagents, or MCP. Claude's permission checks govern writes outside the working directory. |
| `read-only` | Only Read, Glob, and Grep; no shell, edits, subagents, or MCP. |

The restricted settings are tool policies, not OS filesystem isolation.
Public, semi-public, and isolated-context sessions therefore reject this
backend. Images are supplied as local paths that Claude Code can open with
Read; the selected provider/model must accept the resulting image input.
Audio uses the existing transcription pipeline before submission.

For a real CLI, native resume, and interrupt smoke test from a checkout,
see `bin/azimuth-claude-smoke --help`. It uses a fresh temporary state and
does not print raw provider diagnostics.
