# 自定义 OpenAI 兼容端点

[English](custom-providers.md)

在部署的 `config.json` 中注册端点，再通过 harness 路由选择名称和模型；
完整 JSON 示例见[英文版](custom-providers.md)。DSH 使用
`openai-completions`（Chat Completions），Codex app-server 要求
`responses`；端点确实兼容两种协议时才同时配置。

模型名可用上游 ID 或带路由前缀的 `provider/model`，发请求时不会把该
前缀传给上游。DSH 通过 `GET /models` 发现模型，缺失的容量由
`model_capacities` 补齐。Codex 从 `codex_models` 读取模型 ID 和默认
推理强度。可通过 `excluded_models` 和 `excluded_model_prefixes` 隐藏
目录项，或通过 `qualified_model_prefixes` 指定哪些模型始终带路由前缀。

通过 `api_key_env` 指定密钥环境变量名，或用 `api_key_file` 指向权限为
0600 的私有 dotenv 文件。不要把密钥写进会话或路由 JSON。
`base_url_env` 可选；进程环境中的 URL 优先于 `base_url`。
只有当端点确实要绕开环境代理时才打开 `direct_no_proxy`。

已有持久会话或多个工作进程的部署，可给 Core 和所有工作进程设置相同的
`CORTEX_CUSTOM_PROVIDERS_FILE`，指向私有 JSON 文件的绝对路径；
文件只包含端点映射（`custom_providers` 的值，不含外围配置）。
保持 provider 名不变即可沿用相同的原生会话路由身份。

未设置该环境变量时，Azimuthd 会在标准配置目录查找
`custom-providers.json`。`config.json` 中的同名注册项优先。
若需配置池内隔离降级链与独立凭据冷却，参见[自定义端点隔离降级（英文）](cortex/custom-provider-fallback.md)。

### 中转站传输

自定义 provider 同时支持 `http://` 与 `https://`，包括本机、局域网及自建中转站。
如果非回环 HTTP 端点配置了 API Key，`azimuthctl doctor` 只提示 provider 名和目标协议、
主机，不输出密钥、不阻断注册或执行。跨不可信网络请使用 HTTPS，或通过已认证的隧道
访问明文中转站。
