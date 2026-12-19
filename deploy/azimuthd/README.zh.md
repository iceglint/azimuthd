# Linux 托管进程

[English](README.md)

新装请在虚拟环境安装 wheel，再初始化数据（以下路径均为示例）：

```sh
python3 -m venv /opt/azimuthd
/opt/azimuthd/bin/python -m pip install 'azimuthd[qq]'
/opt/azimuthd/bin/azimuthctl init --data-dir /var/lib/azimuthd --platform qq --harness codex
```

让对应目录的所有者安装与初始化。unit 示例使用专用账号和组 `azimuthd`，
请按环境调整路径、服务账号、凭据和 Harness 的 PATH。数据及凭据仅对服务账号
开放。wheel 模式不设 `checkout`；新装无需启动源码部署用的 router、activity、
watchdog 或 scheduler 示例。

| 模式 | 按顺序启动 | 检查点 |
| --- | --- | --- |
| 内置 QQ | OneBot 桥 → `azimuth-qq-gateway` → `azimuthctl service` → `azimuthctl workers` → 按群类型运行 `azimuthctl qq-private`、`qq-public` | 网关 WS 已连接；Core、QQ Host 的 `/health` 正常；`workers-health.json` 有近期心跳；群里收到 `!help` 回复，回执已确认。[完整 QQ 步骤](../../docs/qq-adapter.zh.md)。 |
| 已有 QQ 网关 | 保持现有网关和独立 OneBot listener → service → workers → 对应 QQ Host | 不改订阅和凭据；同一路由不要再开内置网关。 |
| Slack | 配置 Socket Mode 应用和路由 → `python -m azimuthd.surfaces.listener_cli slack --config …` → service → workers → `azimuthctl slack --config … --host-config …` | listener 已连接、Core 和 Host 健康、指定频道能收到 `!help` 回复。[Slack 配置](../standalone/README.zh.md)。 |

Azimuthd 进程都使用同一个 `--config /var/lib/azimuthd/config.json`。
安装 unit 前先编辑并移除 `.example` 后缀；不使用 systemd 也可用前台命令运行。
如果开启包更新，wheel 替换后重启所有仍在使用旧包的进程，或在更新策略中
显式配置完整 unit 列表。Git 模式保留 `checkout`、对应源码导入路径及原有的
代次切换机制，不走 pip 自动更新。

## 安装态命令与 Git 部署

wheel 或源码安装会在选定的 Python 环境生成 `azimuthctl` 与 `azimuth-task`。
需要独立安装态命令时，用专用虚拟环境（此处示例安装 Slack 和 QQ extras）：

```sh
python -m venv /path/to/azimuthd-cli
/path/to/azimuthd-cli/bin/python -m pip install '/path/to/checkout[slack,qq]'
/path/to/azimuthd-cli/bin/azimuthctl --help
/path/to/azimuthd-cli/bin/azimuth-task --help
```

Git 部署中的 systemd 服务仍按配置从运行检出加载代码；不要从检出
`bin/` 软链接这两个安装态入口。当前源码也可在已备齐依赖的环境中
通过 `PYTHONPATH=/path/to/checkout/src python -m azimuthd.core.host.lifecycle.cli` 进入。

工作区工具目录应使用 `azimuth-task` 等租约客户端；不要把宿主管理命令暴露给工作区。
可在私域工作线程运行 `azimuthctl --help`、`azimuthctl watch list` 和 `azimuth-task --help`；
沙盒也可通过 `cortex_task.help`、`cortex_task.request` 调用现有任务接口。
