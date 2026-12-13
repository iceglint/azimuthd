# Custom OpenAI-compatible providers

[简体中文](custom-providers.zh.md)

Put a named endpoint in the deployment's `config.json` and select its
provider and model in the harness route. For example:

```json
{
  "preferred_harness": "dsh",
  "harnesses": {"dsh": {"provider": "example-gateway", "model": "example-chat"}},
  "custom_providers": {
    "example-gateway": {
      "base_url": "https://gateway.example.org/v1",
      "api_key_env": "GATEWAY_API_KEY",
      "wire_api": ["openai-completions", "responses"],
      "model_capacities": {"example-chat": {"context_window": 65536, "max_tokens": 4096}},
      "codex_models": {"example-responses": "low"}
    }
  }
}
```

DSH uses Chat Completions (`openai-completions`); Codex app-server requires
`responses`. Configure both only if the endpoint supports both. Use the upstream
model ID or `provider/model` to disambiguate; the provider prefix is not sent
to the endpoint. DSH discovers models through `GET /models` and uses optional
`model_capacities` for missing limits. Codex lists the configured
`codex_models` (model ID → default effort).
Optional `excluded_models` and `excluded_model_prefixes` hide entries from
DSH discovery, and `qualified_model_prefixes` determines which IDs are always
displayed with the provider prefix.

Supply the key in the service environment or set `api_key_file` to a private
dotenv file (mode 0600). Do not put the key itself in session or route JSON.
Optionally set `base_url_env` to read a URL from the environment or that file;
a process environment value overrides `base_url`. Set `direct_no_proxy`
only if this endpoint should bypass an ambient HTTP proxy.

For hosts with several workers or existing persisted sessions, set
`CORTEX_CUSTOM_PROVIDERS_FILE` consistently for Core and all workers to an
absolute path to a private JSON file containing just the provider map
(the value of `custom_providers`, not the outer config). The endpoint name
must match the existing provider if you want to retain native route bindings.

If the environment variable is unset, Azimuthd looks for
`custom-providers.json` in its standard configuration directory. Entries
in `config.json` override entries of the same name in the registry.
For opt-in pool-only fallback chains and isolated credential cooldowns, see
[isolated fallback for custom providers](cortex/custom-provider-fallback.md).

### Relay transport

Both `http://` and `https://` remain supported for custom providers, including
local and LAN relays. If an API key is set for a non-loopback HTTP endpoint,
`azimuthctl doctor` warns with only the provider name and destination
scheme/host; this does not disable registration or execution. Use HTTPS across
untrusted networks, or protect a plaintext relay with an authenticated tunnel.
