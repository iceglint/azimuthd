# Deterministic model routing

An unconfigured model route has one model candidate. Failure returns its error.
Declare every model change in `routes.json`. The optional fields below work with
route schema versions 1, 2 and 3, including existing installations.

## Policy precedence

Resolve one branch in this order. The selected branch supplies the whole list.

1. A route, model or role declares `no_fallback: true` or `fallbacks: []`. Stop
   on error. A legacy explicit `fallback_harnesses: []` also stops model changes.
2. A nonempty local `fallbacks` supplies its ordered list. A custom provider with
   `isolate_fallback: true` confines candidates to that provider and its declared
   protocols, using `fallback_routes` when a local list is absent. An absent
   pool chain leaves the primary alone. For an unlocked channel default, a
   channel list overrides an inherited nonempty model list. In an isolated pool
   only same-provider entries on declared wire protocols apply; if none apply,
   retain the inherited list or pool default. A stop at either level wins.
   Explicit model switches, pinned choices and bindings moved to another
   channel do not inherit that channel policy.
3. Use the first matching `fallback_rules` entry, otherwise `default_fallbacks`.
   An empty matched list stops resolution. The fields `harness`, `provider` and
   `model` accept case-sensitive glob patterns. All supplied conditions must match.
4. With no declared policy, stop on the primary's error.

An existing explicit nonempty `fallback_harnesses` is consumed as a local legacy
list ahead of global rules. Its order remains stable when the primary changes.
New sessions acquire this field only from explicit configuration. Migrate it to
model specifications to make model identity visible.

Each list item accepts `<harness>/<model>`, a full model object or `role:<name>`.
The primary and duplicate candidates are removed by harness, provider and
upstream model identity. Effort belongs to its model object. The same policy
resolver serves ordinary sessions, worker/review role bindings and inspection.

## Same-harness and cross-harness models

This schema-3 fragment tries the second Codex model and then the DSH model when
the selected branch permits a retryable failure to switch.

```json
{
  "schema_version": 3,
  "model_roles": {
    "default": {"harness": "codex", "model": "primary-model"},
    "worker": "role:default",
    "fast": {"harness": "dsh", "model": "fast-model"},
    "review": "role:default"
  },
  "default_fallbacks": [
    "role:default",
    {"harness": "codex", "model": "backup-model", "effort": "high"},
    "role:fast"
  ],
  "fallback_rules": [
    {"match": {"harness": "agy", "model": "fixed-*"}, "no_fallback": true},
    {"match": {"harness": "codex", "provider": "example-hub"},
     "fallbacks": [{"harness": "dsh", "provider": "example-hub", "model": "backup-model"}]}
  ]
}
```

A route can declare its own policy next to its model.

```json
{"model":"role:worker","fallbacks":["codex/backup-model","dsh/fast-model"]}
```

Declare a fixed-model role with either of these model specifications.

```json
{"harness":"agy","model":"selected-model","no_fallback":true}
```

```json
{"harness":"agy","model":"selected-model","fallbacks":[]}
```

Provider objects include an explicit `provider` field. OpenCode also accepts
`opencode/provider/model`. Provider model IDs retain vendor slashes. For a custom
pool with multiple protocols, declare the supported `wire_api` values and its
ordered `fallback_routes` in the provider registry. [Pool configuration](custom-provider-fallback.md)

AGY account registries provide credentials for the exact same model. The primary
account and configured secondary accounts are considered before the next model
candidate, including when model fallback is disabled. Each account has separate
native history and quota scopes. A model family change always requires a declared
model candidate. Old `agy_family_fallback_model` values have no routing effect.

## Turn-local failure and fallback

| Evidence | Action |
| --- | --- |
| Hard quota, invalid upstream credentials or gateway model forbidden | Consider the next declared candidate when the failed request has no output or side effects |
| Missing local credentials or login | Report the missing local setup. If a backup is configured, it can still be attempted under the same replay rules |
| Transient 429, overload, reset or timeout | Retry the same route with `transient_retry` backoff, then consider the next declared candidate |
| Invalid input, context overflow, refusal, missing local model/configuration or cancellation | Stop with the original error |
| Uncertain submitted outcome | Stop automatic replay and switching |
| Answer output or side effects | Stop cross-candidate switching and replay of the original request. Confirmed transient terminal failures may continue the same native session using references to prior input and work |

Read-only tool observations retain their existing side-effect classification.
Custom-provider model failures use a harness/provider/model quota domain.
Authentication uses a provider credential domain shared by its configured
protocols. OpenCode separates provider/model quota from provider authentication.
AGY uses family/account quota and account authentication domains. These scopes
only deduplicate attempts within a turn. A new turn starts at its own first
candidate; legacy availability files are neither read nor updated.

## Inspect and reproduce

Channel `fallbacks` and `no_fallback` also apply when the primary model comes
from platform defaults or the default role. Explicit selections, pinned
bindings and bindings from another channel retain their own policy. A model's
explicit stop and provider isolation remain authoritative. Unpinned default
bindings recompute channel policy on refresh and persist that current policy.

Structured Codex integrations use async `codex_call(timeout, spec)` or
`codex_call(timeout, *, spec)` to execute the selected full route. The legacy
one-argument callback represents only its first Codex route. Distinct Codex
backups are skipped with that callback and are never attributed as executed.

```sh
azimuthctl inspect target slack:YOUR_CHANNEL --config config.json
azimuthctl inspect target qq:YOUR_GROUP --config config.json --json
python -m pytest tests/core/test_router_policy.py tests/contracts/test_live_policy_e2e.py --junitxml=router-policy.xml
```

Text and JSON expose the policy source, full model/account chain, quota and auth
domains. Inspect does not query live provider health. Doctor checks whether
enabled routes with an isolated AGY or Codex home have their OAuth token file or
auth.json. The check only tests file existence and does not contact the provider. A matched rule is named
by its zero-based `fallback_rules[index]` source. The verification command runs
isolated routing and LivePolicy regressions and emits console and JUnit results.

## Semantic roles and dispatch

Use `coordinator`, `worker`, `multimodal`, `fast`, or `review` to express the
purpose of a run. Custom names and the old `default` alias continue to work.
A legacy configuration with only `default` uses it for `coordinator`; missing
roles inherit `coordinator`. The global `default_fallbacks` is empty unless
explicitly configured. Provider-owned isolated fallback routes stay within
their declared pool.

A route entry may define `model_roles` to override specific roles. For example:

```sh
azimuthctl models set-role worker codex/worker-model --target slack:ROOM --config config.json
azimuthctl send --mode c2c --role worker --text "Implement the agreed change"
```

For C2C new threads, add `--sandbox read-only` or `--sandbox workspace-write`
(HTTP field `sandbox`) to narrow that thread. Omit it to use the channel
configuration. Core rejects a value looser than the target or the source's
sandbox boundary. An explicit narrowing disables approval-based escalation
for that thread. AGY read-only uses its native sandbox plus read-only workspace
mounts (Linux bubblewrap).


`role_rules` is an ordered list on the target route or the top-level document.
A rule such as
`{"match":{"source":"slack:LEAD","target":"slack:ROOM","kind":"repair","stage":"review"},"role":"review"}`
matches exact dispatch facts. First matching target rule wins, then the first
matching global rule. Send with `--dispatch-kind repair --stage review` to apply
that rule. Kinds are `new_thread`, `handoff` and `repair`. An explicit role wins
over rules; explicit model, harness, and effort still select the actual route.
An explicit effort which disagrees with a model suffix fails with
`conflicting_effort`. These match fields do not affect `fallback_rules`. The
accepted choice is bound to the new session and replaying the same delivery
key cannot re-resolve it after a policy change.

`azimuthctl inspect target PLATFORM:CHANNEL --json` shows role predictions and
their fallback chains. `azimuthctl inspect session SESSION --json` distinguishes
the bound primary and its planned fallback from the actual native tuple.
Negotiated transport and audio evidence are attributed only to an observed
binding, not predicted from a model label.

## Live policy domains

`defaults.domains`, `platforms[platform].domains`, and
`groups["platform:channel"].domains` contain named tuning objects. Each domain's
top-level keys resolve group → platform → site; an omitted target resolves
only site policy. The output includes a single document version:
`azimuthctl policy explain [PLATFORM:CHANNEL] --domain NAME --config config.json`.
Edits use the same versioned CAS as behavior policy. Static deployment fields
such as workspace, sandbox and owner cannot be set or deleted through policy.

A service can implement an audience-constrained data operation using
`LivePolicy.require_values`. Supply the host-verified original audience lease
and all requested values (including a comparison baseline). A group
`constraints[capability]` list replaces the site list, including an empty list;
do not merge in an old ACL. A consumer should only return resources that
actually exist and normalize denied and unknown values to the same result.
No list is returned by the check or by target inspection.

## Audio input

Before submitting a typed prompt, the selected native driver negotiates audio
against the actual transport and model. AGY ACP requires both the initialized
agent capability and a verified model; Codex app-server checks the effective
provider's model catalog. Other paths use an available transcript or ASR.
Original audio stays attached to the same input. On native submission there
is no automatic ASR; the retained attachment is marked for lazy transcription.
FFmpeg/ffprobe verify local audio and normalize compatible unverified codecs
when necessary. The five tested native formats need no re-encoding; SILK v3
uses the existing optional pilk decoder. There is no global duration limit for
native audio.
