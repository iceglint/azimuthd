# Audience calibration

New `azimuthctl init` installs the bilingual `general` policy pack by default and
creates a private `profile-preferences.json`. Initialization does not call a model
or ask any preference questions. Existing policy selections (`default`, `all`,
and the four legacy pack IDs) retain their previous meaning. To opt into
software/project and experimental guidance on a new setup, select
`--policy-pack general --policy-pack developer`.

## Local CLI

```sh
azimuthctl init --data-dir ./azimuth-data
azimuthctl doctor --config ./azimuth-data/config.json
azimuthctl calibrate --config ./azimuth-data/config.json
azimuthctl calibrate --config ./azimuth-data/config.json --show
```

Calibration follows the configured harness and model unless explicitly overridden
with `--harness dsh|codex|agy|mock` or `--model MODEL`. Mock is an offline
demonstration of the interaction; it is not a semantic model. Choose a letter or
reply in your own words. Review the resulting card, confirm to save, give a
correction to review another draft, or cancel. `--dry-run` keeps the interaction
but does not save; `--reset` removes the specified layer. CLI writes run with
the local registry operator's filesystem authority. The default entry is the
configured owner; `--user` selects another personal entry. Use `--scope global`
or `--scope channel --channel CHANNEL` for owner-managed shared defaults.

## Slack

With an admitted Slack route and matching workspace/owner registry identity,
start with `!calibrate` and reply in that thread. The service resumes a draft
for the same member and thread after restart. `!calibrate status` displays
your saved card in the conversation where you request it; use a DM if you want
others not to see the card or your answers. `!calibrate cancel` discards the
current draft. `!calibrate reset` removes your personal calibration. Open routes
marked `public: true` deny starts and model-backed replies unless the host has
explicitly set `allow_member_calibration: true`. This does not change Slack
event admission or app subscription requirements.

Only the current speaker's card enters the model prompt; it is skipped in
isolated sessions. Switching away from a personalized native context does
not resume that private context. A fresh native run can carry recent
already-shared text from the thread, not private setup/tool history. The
preference never authorizes external sends, destructive actions or other
scope changes. Calibration uses separate text-only inference, not the thread's
tools or workspace. Do not include secrets in your answers.

Saving a technical preference does not opt the whole deployment into
engineering guidance. The separate `announce_tool_reuse` preference selects
whether to mention tool reuse, not whether to do it. Public/semipublic guards
win first; then explicit route/session, channel profile, personal override,
personal inferred boolean, and default false.

## QQ and self-service help

QQ uses the same confirmation flow: !calibrate or /calibrate (with start,
status, reset or cancel). Drafts are keyed by group and sender; another
member's reply cannot change your draft, and replies consumed by the
questionnaire are not sent to ordinary chat inference. Public groups deny
all calibration actions by default. Enable allow_member_calibration only
for groups where members have been told that their messages and cards are
visible. If the bot receives only mentions, mention it on every answer.

!help integrate in a private workspace shows four ways to personalize:
preferences, a reusable local script, a connected or scheduled tool, and a
read-only handoff to an assistant on your own computer. In general chat,
the assistant can consult the read-only help surface and use your confirmed
communication style; calibration never changes permissions.
