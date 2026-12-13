# Documentation
[简体中文](README.zh.md)

- [Quickstart](quickstart.md): offline demo, DSH, Slack and OneBot.
- [Architecture](architecture.md), [architecture contract](cortex/architecture-contract.md),
  [development workflow](development-workflow.md), and [release contract](RELEASE-SPEC.md).
- [Live policy and runtime inspection](live-policy.md) covers CAS edits, behavior rollback and consumer evidence.
- [Private memory and Trace v5](memory.md) covers zero-model context rebuilding, reset and cold recovery.
- [Deterministic model routing](model-router.md) covers explicit fallback rules, isolated pools and cooldown inspection.
- [Upgrade rehearsal](upgrade-rehearsal.md) covers released-package migration and backup recovery.
- [Policy Packs](policy-packs.md), [Dreaming](dreaming.md), [events](events.md),
  [plugin registry](plugins.md), [bundled local tools](bundled-tools.md),
  [model catalog ranking](cortex/model-order-catalog.md),
  and the [subsystems reference](cortex/unified-subsystems.md).
- [Official plugin examples](../examples/plugins/) and [writing plugins](writing-plugins.md).
- [Writing IM adapters](writing-im-adapters.md): inbound custody, managed actions, archive, observation and commentary.
- [DSH terminal plugin](dsh-plugin.md) and [OneBot v11: private coordinator, az-like public group, and natural-language operations](qq-adapter.md).
- [Slack channel member roles](cortex/slack-channel-member-roles.md) and [explicit deployment extensions](deployment-extensions.md).

- [Audience calibration](audience-calibration.md): opt-in personal communication preferences.

Managed IM supports DSH, OpenAI Codex, AGY and Claude Code. See [custom endpoints](custom-providers.md) ([isolated fallback](cortex/custom-provider-fallback.md)) and [voice transcription](voice.md).

- [Operational security and configurable resource limits](operational-security.md)
- [Claude Code harness](claude-code-harness.md)
- [OpenCode harness](opencode-harness.md), managed Profile and `!m oc/<model>` selection.

In Slack or QQ, send **!help**. It reads the current instance without invoking
a model. See [Quickstart](quickstart.md#discover-features-from-chat) for model
selection and bringing your own workflow, and [audience calibration](audience-calibration.md)
for optional communication preferences.
