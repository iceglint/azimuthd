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
ordered `fallback_routes` in the provider registry. [Pool configuration](cortex/custom-provider-fallback.md)

AGY account registries provide credentials for the exact same model. The primary
account and configured secondary accounts are considered before the next model
candidate, including when model fallback is disabled. Each account has separate
native history and cooldowns. A model family change always requires a declared
model candidate. Old `agy_family_fallback_model` values have no routing effect.

## Failure and cooldown behavior

| Evidence | Action |
| --- | --- |
| Hard quota, invalid credentials or gateway model forbidden | Record the matching cooldown and consider the next declared candidate when the failed request has no output or side effects |
| Transient 429, overload, reset or timeout | Retry the same route with `transient_retry` backoff, then consider the next declared candidate without shared cooldown |
| Invalid input, context overflow, refusal, missing local model/configuration or cancellation | Stop with the original error |
| Uncertain submitted outcome | Stop automatic replay and switching |
| Answer output or side effects | Stop cross-candidate switching and replay of the original request. Confirmed transient terminal failures may continue the same native session using references to prior input and work |

Read-only tool observations retain their existing side-effect classification.
Custom-provider model failures use a harness/provider/model quota domain.
Authentication uses a provider credential domain shared by its configured
protocols. OpenCode separates provider/model quota from provider authentication.
AGY uses family/account quota and account authentication domains.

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
python -m pytest tests/cortex/test_router_policy.py tests/cortex/contracts/test_live_policy_e2e.py --junitxml=router-policy.xml
```

Text and JSON expose the policy source, full model/account chain, quota and auth
domains, cooldown state, reason code, reason text and remaining seconds. Inspection
reads existing state without acquiring recovery probes. A matched rule is named
by its zero-based `fallback_rules[index]` source. The verification command runs
isolated routing and LivePolicy regressions and emits console and JUnit results.
