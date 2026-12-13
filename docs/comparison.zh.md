# 怎么选：直跑 CLI、聊天桥、全能助手，还是 Azimuthd？

[English](comparison.md) · [Azimuthd 快速开始](quickstart.zh.md)

先选够用的工具。一个终端就用 **CLI**；从聊天里遥控编码工具就选**桥接**；想把日常自动化也交给助手就选**全能助手**；QQ 群或 Slack 已经是派活入口、需要查任务和回复究竟到哪一步时，再选 **Azimuthd**。

| 方案 | 什么情况下直接选它 | 规模上来后要核对什么 |
| --- | --- | --- |
| **直跑原生 Harness CLI** | 一个人在终端里工作，想用原生交互，不需要 Bot。不少 CLI 能续接已保存的对话，例如 [Codex CLI](https://developers.openai.com/codex/cli/reference)。 | 续接对话不等于保管 IM 入站任务或记录交付回执；如果这些都不需要，少跑一个服务就是优势。 |
| **聊天桥，如 cc-connect** | 想在聊天里控制本机编码 Agent。一个聊天窗口接一个 Agent 就能起步；[cc-connect](https://github.com/chenhg5/cc-connect) 也支持多项目、多 Bot 中继、会话切换和定时任务，接入渠道较多，包含 QQ 方案。 | 如果主要需要聊天接入和 Agent 控制，优先选桥接。重启恢复重要时，针对你使用的适配器检查已排队输入和回复分别如何处理。 |
| **全能助手，如 OpenClaw** | 想要一个能调用工具、定时跑任务、覆盖编码之外场景的个人助手。OpenClaw 有[多 Agent 路由](https://docs.openclaw.ai/concepts/multi-agent)、[沙箱](https://docs.openclaw.ai/gateway/sandboxing)以及[重启恢复与发送队列](https://docs.openclaw.ai/sessions)。 | 需要的就是这种广覆盖助手时，优先选它；按实际频道核对恢复语义和部署方式。 |
| **Azimuthd** | 希望同一个 Bot 按群把任务分给不同的现有编码 Harness，能查已接收任务和每一段回复的回执。公开 QQ 群可隔离工作区，私有 QQ 群可作为后台任务的调度入口。 | 需运行服务、配置渠道路由与 Harness。Linux 隔离取决于路由、Harness 和系统支持，见[沙箱说明](qq-public-sandbox.md)。内置 QQ 网关面向群聊；主要做好友私聊时，选明确支持该模式的工具。 |

**“持久”具体指什么？** 输入已写入 SQLite 后，新进程能接走同一条队列项；每个输出分段都有独立的投递记录。不包括 OneBot 断线期间没收到的 QQ 消息，也不把崩溃的 shell 命令从中断点续起来。入队、本地终端确认、真实 IM 平台确认是三件事。详见[任务保管契约](cortex/architecture-contract.md)。

**无账号试跑。** 让 coding agent 在新环境按 [llms.txt](../llms.txt) 安装并展示 Mock 回复和回执。要从源码检出复现[重启动图](assets/demo-custody-receipt.gif)，先在新虚拟环境安装项目的基础依赖（如 `python -m pip install -e .`），再运行：

```sh
python scripts/demo_custody_loop.py
# 可选：安装 Pillow 和等宽字体后录制
python scripts/demo_custody_loop.py --gif ./demo-custody-receipt.gif
```

动图把实跑结果排成四屏并停留供阅读：提交队列项、新进程读回同一项、两个输出分段进入发送队列、终端分别确认。不接 Slack 或 QQ，也不测试沙箱。
