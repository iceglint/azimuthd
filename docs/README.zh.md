# 中文文档

[English](README.md) · [项目首页](../README.zh.md)

- [快速开始](quickstart.zh.md)：离线体验、DSH、Slack 和 QQ 接入。
- [架构](architecture.zh.md)：消息如何从监听进入执行，再交付给用户；另见[架构约定](cortex/architecture-contract.md)。
- [私域记忆与 Trace v5（英文）](memory.md)说明 0-LLM 上下文重建、显式重置与冷恢复。
- [确定性模型路由（英文）](model-router.md)与[热配置及应用回执（英文）](live-policy.md)。
- [升级演练（英文）](upgrade-rehearsal.md)涵盖正式旧包迁移与备份恢复。
- [策略包（Policy Packs）](policy-packs.zh.md)、[Dreaming 定时任务](dreaming.zh.md)、[事件](events.zh.md)、[插件注册表与 SDK](plugins.zh.md)、[内置本地工具（英文）](bundled-tools.md)及[子系统参考](cortex/unified-subsystems.zh.md)。
- [官方插件示例](../examples/plugins/)和[插件开发指南](writing-plugins.zh.md)。
- [DSH 终端插件](dsh-plugin.zh.md)、[Slack 独立部署](../deploy/standalone/README.zh.md)和 [QQ / OneBot v11：私域协调器、az-like 公开群与自然语言管理](qq-adapter.zh.md)。
- 进阶运维：[模型目录与降级排序](cortex/model-order-catalog.md)、[Slack 频道成员角色（英文）](cortex/slack-channel-member-roles.md)与[显式部署扩展（英文）](deployment-extensions.md)。
- 维护者参考：[开发流程（英文）](development-workflow.md)、[发布规范（英文）](RELEASE-SPEC.md)。

- [表达偏好校准（英文）](audience-calibration.md)：CLI、Slack 和 QQ 可选的个人校准。

托管 IM 支持 DSH、OpenAI Codex、AGY 和 Claude Code；参见[自定义端点](custom-providers.zh.md)（[隔离降级配置（英文）](cortex/custom-provider-fallback.md)）与[语音转写](voice.zh.md)。

- [部署安全与资源上限配置（英文）](operational-security.md)
- [Claude Code 执行后端](claude-code-harness.zh.md)
- [OpenCode 执行后端（英文）](opencode-harness.md)、独立托管 Profile 与 `!m oc/<model>` 选型。

Slack、QQ 连通后可发 **!help** 即时查看当前实例用法，无需运行模型。
详见[快速开始](quickstart.zh.md)、[QQ 接入](qq-adapter.zh.md)及[个人表达校准](audience-calibration.md)。
