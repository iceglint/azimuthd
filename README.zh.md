# Azimuthd

[![CI](https://github.com/iceglint/azimuthd/actions/workflows/ci.yml/badge.svg)](https://github.com/iceglint/azimuthd/actions/workflows/ci.yml) · [![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-blue)](pyproject.toml) · [![Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-green)](LICENSE)

[English](README.md) · [快速开始](docs/quickstart.zh.md) · [架构](docs/architecture.zh.md) · [中文文档目录](docs/README.zh.md) · [Agent 指南（英文）](llms.txt)

[v0.7.5 更新内容](CHANGELOG.md)

**在 QQ 群或 Slack 里，给你现有的编码 Agent 派活。**
Azimuthd 用 SQLite 保管已接收的任务，把回复带着逐段回执发回原对话。
它负责派活和交付，不替代 Codex、Claude Code 等 Harness。

[直跑 CLI、cc-connect、OpenClaw 与 Azimuthd 怎么选](docs/comparison.zh.md) · [离线快速开始](#30-秒入门)

![QQ、Slack 和本地 CLI 进入 SQLite 收件箱；Azimuthd 按会话路由给现有 Agent，回复进入发件箱并逐段记录回执。](docs/assets/architecture-overview.svg)

## 让 coding agent 安装并验收

```text
先读 https://raw.githubusercontent.com/iceglint/azimuthd/main/llms.txt。
在新建虚拟环境里从 PyPI 安装 Azimuthd。
用全新的 ./demo 目录，按 llms.txt 跑离线 init、doctor 和 chat，展示回复和
已确认的交付回执；如失败，请指出具体命令。未经我明确指定目标，不修改已有配置、
不安装 DSH profile 插件、不连接真实 Slack / QQ 账号。
```

## 看一次进程重启，队列里的任务还在不在

![20 秒本地 Mock：写入进程退出后，新进程读回同一个任务；终端的两段回复分别得到确认。](docs/assets/demo-custody-receipt.gif)

*本地 Mock，不是 QQ / Slack 实机投递。写入进程提交后退出，新进程接走同一条队列项。[复跑并录制](docs/comparison.zh.md)。*

## 选择接入方式

| 入口 | 前置条件 | 第一步 |
| --- | --- | --- |
| 离线 Mock | Python 3.11+，无需账号或密钥 | `azimuthctl init --data-dir ./demo` |
| QQ 群 | `azimuthd[qq]`、自备 OneBot v11 桥、已登录的 Harness | [配置并启动 QQ 托管](docs/qq-adapter.zh.md#使用内置-gateway) |
| Slack | `azimuthd[slack]`、Slack Socket Mode 应用、已登录的 Harness | [配置 Slack](deploy/standalone/README.zh.md) |
| DSH 插件 | 已安装 DSH、Node 24.9+；插件不运行服务 | `dsh plugin --profile tui add dsh-plugin-azimuthd` |

**当前可用：** QQ 私群用协调器接活、分派后台任务；公开 `az_like` 群按请求隔离会话。
QQ 和 Slack 提供 `!help`、`!calibrate`，可用内置 Markdown／公式渲染。
[官方示例插件](examples/plugins/)可按需安装，自动更新默认关闭。

**边界：** QQ 私域是私有群工作台，内置网关不支持 QQ 好友私聊。
任务和分段回执写入 SQLite 后可以跨进程重启保留；OneBot 断线时未收到的消息不会自动补收，
已崩溃的在途命令也不会从中断位置继续。

想看实现？[架构与源码地图](docs/architecture.zh.md) ·
[输入保管与进程边界](docs/cortex/architecture-contract.md) · [Agent 阅读入口](llms.txt)

## 30 秒入门

在 Linux 上准备 Python 3.11+，进入可写目录：

```sh
python -m pip install azimuthd
azimuthctl init --data-dir ./demo
azimuthctl chat --config ./demo/config.json --once ping
# Mock (policy packs active): ping
```

不需要 IM 账号、API Key 或后台服务。加 `--json` 可查看回合、交付 ID 和
回执；不加 `--once` 则从标准输入逐行读入。也可以用
`docker compose run --build --rm chat` 体验。
Azimuthd 优先从 PyPI 安装，可选的 DSH 插件优先从 npm 安装。从 v0.4.0 起，[GitHub Releases](https://github.com/iceglint/azimuthd/releases) 的稳定版也附上经审核的 Python wheel 和 DSH 插件压缩包。下载 wheel 后运行 `python -m pip install ./azimuthd-VERSION-py3-none-any.whl`；插件压缩包安装方法见 [DSH 插件指南](docs/dsh-plugin.zh.md)。从源码安装可在检出目录运行 `python -m pip install .`。

## 场景模板与统一启动

个人工作台、协作与轻聊室、重度记忆公开群、同类服务公开群、前后台双层工作台，可按
[上手指南](docs/quickstart.zh.md)选模板。用 `azimuthctl init` 生成配置，`azimuthctl doctor`
查问题，`azimuthctl up` 托管运行。进程已启动、平台已连接、交付已核验分别报告。

Azimuthd 长期专注 **L3/L4 多 IM 持久控制面**：持久收发、授权、记忆与
[活体分层沙箱](docs/qq-public-sandbox.md)。不自研第一方 L2 Harness。仅需要 API 执行时，
优先采用 OpenCode、Claude Code、Codex CLI 或 DeepSeek Harness（DSH）等成熟工具。
其他 IM 可按[适配器契约](docs/writing-im-adapters.md)接入。

## 从 DSH 终端接入

使用 Node >=24.9、DSH >=0.2.2-rc.5 且 <0.3.0，并选择常用 profile：

```sh
dsh plugin --profile tui add dsh-plugin-azimuthd
```

在该 profile 中请 DSH 预览 Azimuthd 配置。只有显式请求应用时才写入配置。
[DSH 插件指南](docs/dsh-plugin.zh.md)说明如何通过 GitHub Release 备用安装以及凭据边界。

| 能力 | 独立 Azimuthd | DSH 薄插件 |
| --- | --- | --- |
| 持久输入、路由、Harness 执行及交付回执 | 负责执行和状态 | 查询 API |
| 本地 Mock、可选 Slack 与 OneBot v11 | 托管适配器 | 预览配置 |
| Policy Packs、Dreaming、事件及插件目录 | 管理配置和状态 | 暴露对应 CLI/API 操作 |
| 可选 DSH 空回复检查 | 不依赖 | 进程内执行，默认关闭 |

[Policy Packs](docs/policy-packs.zh.md) · [Dreaming](docs/dreaming.zh.md) ·
[事件](docs/events.zh.md) · [插件 SDK](docs/plugins.zh.md) ·
[OneBot v11](docs/qq-adapter.zh.md) · [贡献（英文）](CONTRIBUTING.md) · [安全（英文）](SECURITY.md)

Apache-2.0，见 [LICENSE（英文原文）](LICENSE)。

托管 IM 支持 DSH、OpenAI Codex、AGY 和 Claude Code；参见[自定义端点](docs/custom-providers.zh.md)与[语音转写](docs/voice.zh.md)。

### 包更新

默认不自动安装。`azimuthctl doctor` 可通过 24 小时只读缓存提示正式新版。
在 `config.json` 写入 `"auto_update": true` 或运行 `azimuthctl update --enable`
开启；`azimuthctl update --dry-run` 可预览。Slack／QQ 可用 `!update status`
查状态，owner 可用 `!update every 6h` 调节节奏。Git／editable、容器、系统托管
Python 和只读环境不会被改动。`AZIMUTHD_NO_AUTO_UPDATE=1` 停止安装，
`AZIMUTHD_NO_UPDATE_CHECK=1` 停止注册表探测。详见
[快速开始](docs/quickstart.zh.md#包更新)和 [DSH 插件](docs/dsh-plugin.zh.md#插件更新)。
