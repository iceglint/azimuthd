# 插件注册表与 SDK

[English](plugins.md) · [中文文档目录](README.zh.md)

可运行的插件见[官方示例](../examples/plugins/)与[插件开发指南](writing-plugins.zh.md)。

在宿主所有者管理的目录中，每个插件使用一个 `plugin.json`，例如 `plugins/notes/plugin.json`：

```json
{
  "name": "notes",
  "command": "notes",
  "access": "public",
  "operations": {
    "lookup": {"subcommand": "find", "access": "public"},
    "edit": {"subcommand": "edit", "access": "private"}
  }
}
```

`access` 声明可纳入授权的范围，不直接授予权限。默认公开目录只包含 `public` 插件的 `public` 调用形式；其他形式需由宿主策略纳入当前授权（例如私有安装）。没有子命令时，用插件名标识调用；有子命令时用 `插件名:操作名`，例如 `notes edit` 对应 `notes:edit`。启动前，宿主核对实际参数是否匹配清单，并检查签发的当轮授权是否同时包含 `plugin.invoke` 和对应插件选择器。工具卡不授予权限。

```sh
azimuthctl plugins list --plugins-dir plugins --json
azimuthctl plugins sync --plugins-dir plugins --workspace workspace
azimuthctl plugins verify --plugins-dir plugins --workspace workspace
```

本机独立运行 `list` 不需要手填授权文件。托管任务用 `GET /v1/grant` 查看当轮目录。在由适配器管理的会话中，用 `POST /v1/operation`、请求体 `{"operation":"catalog","payload":{}}` 发现适配器操作；MCP 的 `plugin(command, args)` 带原任务租约转发到相应的 `plugin.<command>` 操作。

`sync` 把工作区共同可用的调用形式写入 `.cortex/plugins/INDEX.md` 与工具卡。该目录专供生成结果；未绑定的临时工作区按安全交集投影，结果可能少于本机 `list`。另见[工作区投影](unified-subsystems.zh.md#插件注册表)。

## 服务型示例：Markdown 转图

内置 `markdown-images` 的 `md-render health` 与 `md-render render`
可纳入默认公开授权。`md-render send` 为 `scoped`，当前插件授权须包含
`markdown-images:send`，且任务须有权向实际目的地投递。

该工具不反向依赖 Core。托管调用须由宿主配置 `markdown-images`
发布路由，并持有当前任务租约；不能覆盖服务地址，也不能读取工作区外的文件。
`send` 逐页向当前任务投递，等待确认后返回每页交付 ID。投递未确认时保留本次
输出，便于用原前缀和同一输入续试。插件清单不自动发布网络服务，也不授予
Task API 权限。参见[运行时安装](../deploy/standalone/README.zh.md#富排版)。
