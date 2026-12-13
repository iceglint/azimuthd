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

`public` 表示在宿主授权的前提下可用于公开上下文；`private` 仅适用于私有 Controller；`scoped` 需要向指定 Controller 授权。宿主策略文件可为指定身份授权，也可拒绝某个插件或操作；拒绝优先。调用前，宿主工具必须用可信的调用者身份与命令参数调用 `cortex.plugins.registry.Registry.authorize()`。提示里的插件目录不是授权。

```sh
azimuthctl plugins list --plugins-dir plugins --controller-id local --access-tier private --json
azimuthctl plugins sync --plugins-dir plugins --controller-id local --access-tier private --workspace workspace
azimuthctl plugins verify --plugins-dir plugins --controller-id local --access-tier private --workspace workspace
```

生成步骤会为符合条件的操作创建 `.cortex/plugins/INDEX.md` 与工具卡。不要手动往该目录放文件。工作区由多个身份共用时，传入所有相关身份，计算共同可用的目录。另见[清单与访问控制示例](cortex/unified-subsystems.zh.md#插件注册表)。

## 服务型示例：Markdown 转图

内置 `markdown-images` 允许公开身份执行 `md-render health` 与
`md-render render`。`md-render send` 为 `scoped`，需对指定 Controller
授予 `markdown-images:send`；拒绝同名权限可覆盖授权。注册表按主命令
`md-render` 和子命令核权，安装别名供本地 CLI 使用。

该工具不反向依赖 Core。公开或受管会话须由宿主配置 `markdown-images`
发布路由，并持有当前任务租约；不能覆盖服务地址，也不能读取工作区外的文件。
`send` 逐页向当前任务投递，等待确认后返回每页交付 ID。投递未确认时保留本次
输出，便于用原前缀和同一输入续试。插件清单不自动发布网络服务，也不授予
Task API 权限。参见[运行时安装](../deploy/standalone/README.zh.md#富排版)。
