# 插件开发指南

[English](writing-plugins.md)

便携 CLI 插件由宿主管理的清单、工具卡和 PATH 上的可执行命令组成：

```text
plugins/
  my-plugin/
    plugin.json
    PLUGIN.md
    my-command
    README.md
```

在 `plugin.json` 中填写 `name`、`command`、`access`、`doc`（插件目录内的路径）、
`category` 和检索关键词 `keywords`。每项操作声明独立的 `subcommand`、`access`
和简要 `summary`。在 `PLUGIN.md` 交代调用方法、输出、状态位置和副作用。
权限模型和清单示例见[插件注册表与 SDK](plugins.zh.md)。

## 挂载和验收官方示例

先安装 Azimuthd，再从源码检出或解压后的源码包根目录运行：

```sh
plugins="$PWD/examples/plugins"
export PATH="$plugins/reading-reuse:$plugins/independent-review:$plugins/deferred-revisit:$PATH"
workspace="$(mktemp -d)"

azimuthctl plugins list --plugins-dir "$plugins" --controller-id local --access-tier private
azimuthctl plugins sync --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"
azimuthctl plugins verify --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"

azimuth-reading-reuse stats --workspace "$workspace"
azimuth-independent-review dispatch --dry-run --title "示例" --draft "请审阅这项改动。"
azimuth-revisit schedule --workspace "$workspace" --dry-run --in 48h --title "回访" --goal "核对结果"
```

`list` 列出符合所选身份的操作，`sync` 把目录投影到指定工作区，
`verify` 检查生成结果。`.cortex/plugins/INDEX.md` 和对应工具卡载有调用入口。
请在临时工作区试用，或把示例并入实际工作区的宿主插件注册表：
`sync` 管理生成的卡片，只投影示例可能替换已有投影。投影不会安装命令或授予权限；
正式安装时，把可信命令放进实际执行进程的 PATH。

## 可以借鉴的三种写法

- [reading-reuse](../examples/plugins/reading-reuse/)：用 SQLite 保存已完成的阅读，
  共享数据库时也按工作区过滤；读源文档或笔记前检查解析后的路径，
  复用笔记前对比版本。全文检索用 [SQLite FTS5](https://www.sqlite.org/fts5.html)。
- [independent-review](../examples/plugins/independent-review/)：本地预览 Task API 载荷，
  只向宿主配置的 API 基地址发送租约，由控制面授权任务租约和目的地。SQLite 名额防止重复派审，固定请求键用于 API
  去重。无需唤醒原线程的裁决走 `display`，需原线程处理的走 `c2c`。
  拿到交付 ID 只表示受理，送达要另看回执。

- [deferred-revisit](../examples/plugins/deferred-revisit/)：用持久定时器到期另开工作线程，
  传递启动文档路径；延期轮次和结单由插件的 SQLite 账本管理。

三项示例都只使用 Python 标准库。随源码树和源码包分发，不打进 wheel，
也不会随 `azimuthctl init` 默认启用。提示词和工具卡不是权限控制；
托管调用应由宿主按实际 Controller、访问级别和调用参数授权。
不要把数据库、凭据、部署专属配置放入公开目录或提交到源码库；用独立的文件权限保护状态。
