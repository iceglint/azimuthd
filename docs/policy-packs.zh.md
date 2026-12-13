# 策略包（Policy Packs）

[English](policy-packs.md) · [中文文档目录](README.zh.md)

策略包是随版本发布的指导，不是从用户交互中收集的偏好，也不会授予使用工具或访问受保护工作区的权限。

| ID | 指导内容 |
| --- | --- |
| `general` | 新安装默认：查证事实、守住范围、交付可用结果。 |
| `developer` | 显式启用软件研发和实验方法（保留原四个策略包的内容）。 |
| `execution-closure` | 验证用户实际收到的结果，并完成已授权的工作。 |
| `epistemic-probing` | 自行查清可核实的事实，只在真正需要用户决策时提问。 |
| `constraint-hierarchy` | 区分不可变约束与可调整的实现选择。 |
| `delivery-readability` | 使交付格式和会话位置符合实际接收方的需要。 |

```sh
azimuthctl packs list --json
azimuthctl packs render execution-closure
azimuthctl init --data-dir ./demo --policy-pack execution-closure --policy-pack delivery-readability
```

路由可以指定有序列表、`"default"`、`"all"` 或 `"none"`；空列表也会禁用策略包。优先级依次是路由、平台默认、全局默认。从路由删除选择器后，下一次绑定刷新会从会话中移除这一显式配置。现有显式配置与隔离规则仍然适用；隔离的提示上下文不会注入策略包。
