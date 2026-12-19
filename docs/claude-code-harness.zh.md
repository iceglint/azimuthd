# Claude Code 执行后端

[English](claude-code-harness.md)

在 Linux 上安装 Claude Code，并确保 PATH 中能找到 `claude`，也可以设置
`AZIMUTH_CLAUDE_EXECUTABLE` 或 `harnesses.claude.executable`。然后运行：

```sh
azimuthctl init --harness claude --platform cli --data-dir ./azimuth-claude
azimuthctl doctor --config ./azimuth-claude/config.json
azimuthctl chat --config ./azimuth-claude/config.json --once '你好'
```

直连 Anthropic 时，用服务账号运行 `claude auth login`，或在服务环境中提供
`ANTHROPIC_API_KEY`。也可用 `api_key_file` 指向私有 dotenv 文件；
`api_key_env` 指定文件里的变量名（未配文件时指定环境变量名）。不要把密钥直接
写进 Azimuthd 的 JSON 配置。Doctor 检查可执行文件和本地认证配置，不发送模型请求，
也不核验额度。
没有 API 凭据时，Azimuthd 先检查 Linux 原生登录文件是否存在，再用 Claude Code 自己的
认证状态确认登录；不会读取或复制原生凭据。

接入 DeepSeek 时，在生成的配置中补充：

```json
{
  "harnesses": {
    "claude": {
      "base_url": "https://api.deepseek.com/anthropic",
      "api_key_env": "DEEPSEEK_API_KEY",
      "model": "deepseek-flash",
      "small_fast_model": "deepseek-flash",
      "effort": "low",
      "no_proxy": true,
      "sandbox": "workspace-write"
    }
  }
}
```

在服务环境中提供该变量，或另加 `api_key_file`。兼容端点默认用 bearer 认证；
需要 `x-api-key` 时设 `auth_type: "api_key"`。`no_proxy: true`
只把当前端点的主机名加进代理排除表。为防止串用，新增自定义端点不会继承
指向其他服务的 Anthropic 密钥。反过来，显式选择凭据但未配置路由端点时，
使用 Anthropic 官方端点，不会继承宿主环境中的自定义 URL。参见 [DeepSeek 接入指南](https://api-docs.deepseek.com/quick_start/agent_integrations/claude_code/)
与 [Claude Code CLI 参数](https://code.claude.com/docs/en/cli-reference)。

Claude Code 在指定工作区运行，历史留在原生状态目录（可用
`environment.CLAUDE_CONFIG_DIR` 覆盖）。续接需要状态目录和工作区路径不变。
适配器使用 `stream-json`：CLI 初始化不代表已消费输入，收到供应商响应或成功结果
才记录消费与原生会话 ID。如果在任何供应商活动之前明确收到“会话不存在”，只重建
一次并传入提示。活跃请求期间收到的补充输入，在当前请求结束后送入同一原生会话，
不会撤销已经执行的工具动作。

| Azimuthd 权限配置 | Claude 行为 |
| --- | --- |
| `danger-full-access`（受信私有工作区默认） | 默认绕过 Claude 权限确认；可用 `permission_mode` 收紧。通过临时的严格 MCP 配置挂载宿主配置的工作区及任务服务器。 |
| `workspace-write` | `acceptEdits` 加文件工具；无 Shell、子代理或 MCP。工作区外的写入由 Claude 权限规则处理。 |
| `read-only` | 只启用 Read、Glob、Grep；无 Shell、编辑、子代理或 MCP。 |

上述限制是工具权限，不是操作系统级文件隔离。因此公开、半公开及隔离上下文会话
会拒绝使用该后端。图片以本地路径交给 Claude Code 用 Read 打开，所选模型及端点
需要支持图片输入。音频沿用 Azimuthd 的转写流程，转写完成后才提交。

在源码检出中运行 `bin/azimuth-claude-smoke --help`，可查看真实 CLI、续接和中断
冒烟测试的用法；它使用临时状态目录，不输出原始供应商诊断。
