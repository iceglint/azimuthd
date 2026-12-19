# 在 DeepSeek Harness 中使用 Azimuthd

[English](dsh-plugin.md) · [中文文档目录](README.zh.md)

准备 Node **≥24.9**、PATH 上的 pnpm，以及符合 `>=0.2.2-rc.5 <0.3.0-0` 的 DSH。把下面的 `tui` 换成你使用的 profile：

```sh
dsh plugin --profile tui add dsh-plugin-azimuthd
```

若 npm 不可用，可从 v0.4.0 起的稳定版 [GitHub Releases](https://github.com/iceglint/azimuthd/releases) 下载插件 tarball，把绝对路径传给 `dsh plugin --profile tui add`。

应用配置前，在运行 DSH 的主机上执行 `python -m pip install azimuthd`；插件从 PATH 调用 `azimuthctl`。在选定的 profile 中，请 DSH 先预览配置。要应用时，明确提供数据目录的绝对路径并请求写入。将 `AZIMUTH_CONFIG` 指向生成的配置，再重新打开 DSH。使用 `AZIMUTH_API_URL` 或插件的 `apiUrl` 选择可信的 API 地址。离线配置不会启动 Core，也不会调用模型。

| 工具 | 行为 |
| --- | --- |
| `azimuth_status` | 读取 CLI 和配置，分别报告本地是否可用、API 是否健康。 |
| `azimuth_setup` | 默认只预览；明确应用才运行 init 和 doctor，并核对生成文件的权限。 |
| `azimuth_control` | 查看策略包、Dreaming 计划与状态、插件目录；使用有权的任务租约或服务凭据访问事件。 |

进程内的可选 `enableTurnCritic` 默认关闭；它只在最终回复为空时请求补答，不做事实核查。不要在不可信的 DSH profile 中安装这个宿主管理插件；它不会在 Azimuthd 的公开或桥接环境中注册。设置、验证和卸载方法见[插件包中文说明](../packages/dsh-plugin-azimuthd/README.zh.md)。

## 插件更新

npm 插件可独立开启更新。在目标 profile 的 `cordis.patch.yml` 插件条目中加入：

```yaml
- id: azimuthd
  config:
    autoUpdate: true
    autoUpdateScope: stable
    autoUpdateIntervalHours: 24
```

只有无法推断安装目录时才需要指定 `autoUpdateProfile`。更新调用本机
`dsh plugin`，用 `flock` 防止同 profile 并发修改，下次启动生效；跳过
`desktop`、公开／半公开和托管任务会话。Python 更新也可联动对齐已安装插件。
[快速开始](quickstart.zh.md#包更新)中的两个急停开关对两端都有效。
`azimuth_status` 或 `azimuth_control` 的 `action: "update_status"` 只报告
插件、Core 版本与漂移，不启动安装。
