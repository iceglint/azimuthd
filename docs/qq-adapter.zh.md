# 通过 OneBot v11 接入 QQ

[English](qq-adapter.md) · [中文文档目录](README.zh.md)

安装 `azimuthd[qq]`，自行准备一个 **OneBot v11 桥**（例如 NapCat、LLOneBot、
Lagrange）。Azimuthd 不安装或操作 QQ 客户端。同一账号和路由选择一种 Gateway：

- **内置本地 Gateway（新装推荐）**：运行
  `azimuth-qq-gateway --config ./qq-state/config.json`。它连接桥的正向 WebSocket，
  用本地 SQLite 保存消息和 ACK 位置，并通过 OneBot 标准 HTTP 动作发送消息、取回媒体。
- **已有外接 Gateway**：保持 `providers.qq.base_url`（或 `AZIMUTH_QQ_GATEWAY_URL`）、
  独立 QQ 监听进程及现有凭据不变，不启动内置 Gateway。不要为同一账号、路由同时运行两套监听。

全新安装优先走[托管上手路径](quickstart.md#3-add-a-real-im-adapter)：把 QQ 账号、群号和
OneBot 地址传给 `azimuthctl init`，再运行 `doctor` 与 `up`，无需手写路由 JSON。

1. **配置就绪：**运行 `doctor --json`，按 `setup_issues` 修复缺失或不可读的 token 文件；
   `ok: true` 仍可表示离线配置检查通过。
2. **平台已连：**运行 `up`，观察 `platform connected=yes`。
3. **首条目标回执：**在指定群中发 `!help`（公开群先 @ 机器人），确认回复在原群出现，
   并核对该群的 `delivery_by_channel`。启动不会代发测试消息。

下文的分进程启动仅供高级排障或独立托管；不要对同一实例同时运行手工命令和 `up`。
前台的 `up` 不自动拉起退出的子进程，生产请用带 `Restart=on-failure` 的 systemd 单元。
本机回环联调允许不设令牌。跨主机运行请给 OneBot 配置访问令牌，并将对应
的文件路径交给 `--onebot-token-file`；网关自身若绑定非回环地址，还必须
独立配置 `local_gateway.token_file`。

## 使用内置 Gateway

1. 先在 Linux 虚拟环境安装并初始化。示例用已可登录的 Codex CLI；
   换用其他 Harness 时，先确认服务账号能直接运行它。

   ```sh
   python3 -m venv .venv
   . .venv/bin/activate
   python -m pip install 'azimuthd[qq]'
   azimuthctl init --data-dir ./qq-state --platform qq --harness codex
   ```

2. 在生成的 `config.json` 中加入以下配置。HTTP 和 WS 地址换成你自己的桥。
   如桥启用了 Access Token，把它放在配置文件旁的 `onebot.token`，
   使用仅服务账号可读的权限，不放入 Agent 工作区；没有令牌则省略 `onebot_token_file`。
   下例相对路径以 `config.json` 所在目录为准。

```json
{
  "providers": {
    "qq": {
      "base_url": "http://127.0.0.1:9088",
      "bot_user_id": "100000001",
      "owner_user_id": "100000002",
      "factory": "azimuthd.surfaces.qq.product.provider:create_provider",
      "binding_factory": "azimuthd.surfaces.qq.product.bindings:create_bindings",
      "onebot_token_file": "onebot.token",
      "local_gateway": {
        "onebot_http_url": "http://127.0.0.1:3000",
        "onebot_ws_url": "ws://127.0.0.1:3001/",
        "media_roots": [],
        "media_origins": []
      }
    }
  }
}
```

   NapCat 中确认使用 **OneBot 11 的 WebSocket 服务器（正向 WS）**和
   **HTTP 服务器**，不是 WebSocket 客户端（反向 WS）。两端推荐在本机绑定，
   端口以自己的 NapCat 网络配置为准；下表是示例。

   | 配置项 | 连接方向 | 示例 |
   | --- | --- | --- |
   | `providers.qq.base_url` | Core／QQ Host → Azimuthd 网关 | `http://127.0.0.1:9088` |
   | `local_gateway.onebot_http_url` | 网关 → NapCat HTTP 动作（发送／查消息） | `http://127.0.0.1:3000` |
   | `local_gateway.onebot_ws_url` | 网关 → NapCat 正向 WS（接事件） | `ws://127.0.0.1:3001/` |

3. 在 v3 `routes.json` 的 `platforms.qq.groups` 下添加群。群号是对象的键；
   机器人账号须已在群内。私域工作台：

```json
{"100000011": {
  "name": "research",
  "access": "private",
  "authorized_senders": ["100000002"]
}}
```

   公开社群（az-like）：

```json
{"100000022": {
  "access": "public",
  "preset": "az_like"
}}
```

   在 `config.json` 设置 `providers.qq.bot_user_id` 和
   `providers.qq.owner_user_id`；允许发消息的人不自动成为 owner。
   模型依次继承 `defaults.qq.model`、`model_roles.default`。
   私群工作区默认在 `defaults.workspace_root`（缺省 `<data_dir>/workspaces`）下按群分开；
   公开群使用独立的 `<data_dir>/public/<group_id>/{workspace,codex-home,agy-home}`。

4. 在四个终端分别激活同一个虚拟环境，从同一个目录按顺序启动：

   ```sh
   azimuth-qq-gateway --config ./qq-state/config.json
   azimuthctl service --config ./qq-state/config.json
   azimuthctl workers --config ./qq-state/config.json
   azimuthctl qq-private --config ./qq-state/config.json
   ```

   网关 `http://127.0.0.1:9088/health` 的 `onebot_ws_connected` 应为
   `true`，`/api/groups` 有已配置群。Core 的 `http://127.0.0.1:18184/health`
   应正常，`qq-state/workers-health.json` 应随心跳更新，
   `http://127.0.0.1:18185/health` 应显示私群。公开群另启动
   `azimuthctl qq-public --config ./qq-state/config.json`（默认健康端口 18186）。
   不需要源码目录或预建历史库。若 Unix socket 路径太长，改用较短的数据目录。

5. 从获授权账号在私群发 `!help`（公开群发 `@机器人 !help`），看到回复后，
   在服务宿主用 SQLite CLI 只读核对实际回执（只选最近几条）：

   ```sh
   sqlite3 -readonly ./qq-state/core.sqlite3      'SELECT d.target,d.state,p.state,p.receipt FROM deliveries d JOIN delivery_parts p USING (delivery_id) ORDER BY d.created DESC,p.ordinal LIMIT 5;'
   ```

   对应行的整条交付为 `delivered`，各分段为 `delivered` 且回执为 `confirmed`，回执含消息 ID。
   再发一条简单任务核对 Harness 也能返回。私域指私有群；内置网关不支持 QQ 好友私聊。

### 多群分工作台，单群协调并发

私域群默认用一个主线程协调。可以直接说「把这件事转后台做」「哪些活在跑」
或「把过程合并成一张卡」。后台按 `model_roles.worker` 执行；没单设时复用
默认角色。没配 `fast` 或调用失败时，按规则判断续聊和生成阶段进展卡。
旧配置可显式保留 `routed`（消息分给工作子线程）或 `direct`（不启用协调协议）。

私域 owner 可以直接说「接入某个群」或「把某个群切到直聊模式」。助手先展示群、
模式、工作区和生效模型；另发一条预览给出的确认句后才会写配置，其他人或另一
份预览的确认不会生效。终端也可以用 `azimuthctl qq groups`、
`azimuthctl qq add-group 100000011 --access private` 和
`azimuthctl qq set-mode 100000011 --mode direct`。改执行模式不会迁移已有群的公私域。

公开预设默认响应 @，独立请求分会话，只允许同人引用或短窗续聊（引用 900 秒、
不引用的明确续聊 180 秒、最多六轮）；使用紧凑群上下文与原生 @。支持合并转发的
桥可把超过 450 字符的文本合并为长卡。普通成员不能列模型目录、校准或写配置；
配置的 QQ owner 可以切换本群模型。社群开关可在路由顶层单独开启：
`status_reactions`、`active_participation`、`group_schedules`。
内置网关复用所配置桥的合并转发能力；不支持该扩展的桥不能发送原生过程卡。

### 数据、媒体和网络

- 默认监听 `127.0.0.1:9088`，数据库默认是本地文件系统上的
  `<data_dir>/qq-gateway/gateway.sqlite3`。可明确设置 `local_gateway.host`、
  `port`、`data_dir`；provider 和路由中的网关地址需与其对应。非回环绑定
  必须指定客户端访问地址 `providers.qq.base_url` 和 `local_gateway.token_file`；
  为 provider 和 QQ Host 配置对应的 Bearer 凭据，并用防火墙和 TLS 反代限制访问。
  这是受信任的适配器 API，不是供 Agent 或多租户直连的服务。
- 桥返回本地文件路径时，在 `media_roots` 中只列专用媒体缓存目录（不用就删掉示例）；
  网关与桥须能看到相同文件路径。桥返回 URL 时，在 `media_origins` 中列出信任的精确
  `scheme://host[:port]`。两项默认均为空，避免让消息驱动网关任意读本机路径或请求内部服务（SSRF）。只在使用时加入最小范围，例如 `"media_roots": ["/var/lib/onebot/media"]`（目录须已存在），或 `"media_origins": ["http://127.0.0.1:3000"]`（仅当该地址确实托管可信媒体）。任意来源、越界路径和重定向均被拒绝。
  域名须解析为公网地址；如可信桥在私网提供媒体，显式使用其 IP 来源。
- 图片和语音按消息与媒体序号取回。每次媒体读取上限为 16 MiB、15 秒。网关优先向桥请求
  WAV；如果仅返回 SILK，可在网关环境安装可选的 `pilk`，网关将解码后的 PCM
  封装为 WAV（不需要网关侧 FFmpeg）；没有解码器时返回 `silk_decoder_unavailable`。
- 内置模式覆盖标准群消息、可靠入站、历史和图片/语音读取。支持 `set_msg_emoji_like` 的桥可用状态贴表情；移动端
  Presence、依赖扩展 API 的语音回传工作流，以及非标准文件/贴纸操作仍使用相应的外接网关。
  标准 OneBot `record` 消息段可通过规范发送 API 转发。
- SQLite 跨重启保留消息与各消费者确认位置；未收到匹配的 ACK 前，消息保持待交接。
  OneBot v11 不保证补发网关断线期间产生的 WS 事件，所以网关应独立于 Core 更新及重启。

## 路由隔离和回合超时

**私域：**只把获授权的所有者和协作者绑定到选定工作区，以便远程控制或在任务运行中交互。**公开群：**使用隔离的工作区、后端状态和工具策略，不得访问私域宿主。路由里的 `scope` 只标识类别，不会自动创建沙箱；启用该群监听前要配置并验证公开执行策略。不得回退到私域所有者的工作区或凭据。新部署投入使用前，在每条已授权路由上验证允许的消息确实收到回执。

在 QQ 群路由上设置 `turn_timeout_seconds`（与 `agent`、`configuration` 同级）可覆盖该群的回合预算。JSON `null` 关闭回合期限，包含重试和回退；设置为正数表示秒数。运行时仍会检查原生启动和传输，任务凭据仍使用由工作进程续期的租约。用户中断和工作进程丢失后的恢复机制不变。

群路由未覆盖时，`configuration.agy.turn_timeout_seconds` 可为持久会话及按请求建会话设定 AGY 回合预算。若也未设置，AGY 沿用该群生效的 `configuration.codex.turn_timeout_seconds`，与原来持久会话的行为相同。旧的 `print_timeout_seconds` 和 `process_timeout_seconds` 为兼容仍可读取，但不设定 ACP 回合期限。如果此前通过 `print_timeout_seconds` 为按请求会话刻意设置了期限，请将其显式迁到 `agy.turn_timeout_seconds`。

[语音转写与 QQ SILK 格式说明](voice.zh.md)。

### 帮助与个人校准

发 !help、!h 或 /help；可带 commands、models、integrate 主题，允许
全角 ！。如果该群只订阅 @ 消息，命令和每条校准续答都要 @机器人；
帮助功能不改变网关收消息的范围。路由允许时，引用旧回复可继续那次对话。

!m 查看模型，!m list 查询已开放的目录。能切换时，可直接复制帮助
给出的 !m HARNESS/MODEL；也支持 /model 别名。设置
model_list_enabled: false 后仍可查当前模型。

发 !calibrate 或 /calibrate 开始；可带 start、status、reset、cancel。
续答只推进发言人自己在本群的草稿。公开群须在绑定中显式设置
allow_member_calibration: true 才开放。问答和确认卡在发送它们的群里
可见；不希望其他成员看到时，请在受限群操作，不要提交秘密。

### 回复呈现与回合状态贴表情

普通回复直接发文本；结构化 Markdown 在配置并连通可选渲染器（默认回环端口 `18187`，可用 `renderer_port`、`AZIMUTH_RENDER_PORT` 或 `azimuthctl render serve --port PORT` 覆盖）时渲染发送，不可达时降级为原始可读文本。

v3 QQ 路由在私域、公开群默认启用状态贴表情：👀（已接单）、🛠（工具活动）、⏳（原生后台运行中）、✅（确认完成），终端回合超时另附简短文本提示。对单个群设置 `"status_reactions": false` 可关闭内置序列；已指定自定义工作/完成表情的路由维持原配置，除非显式启用。内置网关使用 OneBot 的 `set_msg_emoji_like` 扩展，只对已配置会话写入，不写仅归档群；协议端不支持该扩展时正常回复不受影响。


## 公开 QQ fast 的授权

在受信任部署的单个公开群路由中设置 fast_provider_access。DSH 仅使用匹配候选
Provider 的条目；必须明确指定群专用密钥文件的绝对路径和 HTTP(S) 端点，不读取
宿主的默认密钥文件、环境变量或 Provider 端点。

```json
{
  "fast_provider_access": {
    "deepseek-official": {
      "api_key_file": "/path/to/group-only.env",
      "base_url": "https://api.example.org"
    }
  }
}
```

例如内建 DeepSeek 的密钥文件使用 DEEPSEEK_API_KEY；自定义 DSH Provider 默认
使用 DSH_API_KEY，可在同一授权条目显式配置 api_key_env。直连 deepseek_http
使用 deepseek-official 授权，但 base_url 应填写完整 JSON completion URL。
密钥文件应放在群工作区之外，由部署维护。缺少授权时跳过该候选，继续同一
策略允许的链，或走本地规则；私域默认配置不变。
