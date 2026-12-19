# Isolated fallback for custom providers

An interactive route may opt into pool-only fallback in the deployment's
`custom-providers.json`. Under that provider's existing entry, add:

```json
{
  "isolate_fallback": true,
  "fallback_routes": {
    "codex": [
      {"backend": "codex", "model": "gpt-6.2-sol"},
      {"backend": "codex", "model": "gpt-6.1-sol"},
      {"backend": "codex", "model": "gpt-6-sol"},
      {"backend": "dsh", "model": "deepseek-v4-pro"},
      {"backend": "dsh", "model": "glm-5.3"}
    ],
    "dsh": [
      {"backend": "dsh", "model": "deepseek-v4-pro"},
      {"backend": "dsh", "model": "glm-5.3"},
      {"backend": "dsh", "model": "deepseek-v4.1-flash"}
    ]
  }
}
```

This is an example fragment; retain the existing endpoints, wire APIs, model
metadata and credential references. Model names in the chain are upstream IDs.
The selected model remains primary. If it appears in the list for its backend,
only entries after it are fallback candidates. An unlisted model uses the
entire chain for its backend. Both protocols must be declared before any
cross-protocol route is used. An absent chain is primary-only for that backend.
Local `no_fallback: true`, `fallbacks: []` and legacy session
`fallback_harnesses: []` stop on the primary's error. A nonempty local fallback
list is confined to the same provider and its declared protocols. An isolated
pool excludes global rules and defaults, including when its chain is absent.
Other routes use the explicit policy described in [model routing](model-router.md).

Same-provider Codex model changes keep the native thread and effort. DSH
targets take the chosen model's capacity and a route-specific native identity;
on a protocol change Cortex uses the existing continuation context. Receipt,
cancellation and side-effect checks continue to govern whether it is safe to
resume a failed turn.

HTTP 403 without specific invalid-key evidence cools only the affected model on
that protocol. HTTP 401 or explicit credential failure uses a single credential
cooldown shared by both protocols. Old backend/provider and model-family keys
do not gate the new scopes. No production state reset is required.

Inspect the resolved interactive candidate chain, rule source and cooldowns
without model calls. The scopes deduplicate attempts only within a turn.

```sh
azimuthctl inspect target slack:YOUR_CHANNEL --config config.json --json
```

See `tests/core/test_router_policy.py` for the model order, exhaustion and native
protocol regression. An unlocked channel's explicit nonempty list overrides an
inherited nonempty model list only for entries in the same pool and supported
protocols. If none qualify, the inherited model policy or pool chain remains.
An explicit channel stop still takes precedence, as does an inherited model stop.
