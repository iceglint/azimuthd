# 快速开始

单账号不用写切换规则：`azimuthctl init` 可发现本机登录或环境变量，
本地安装可直接选一个导入并绑定。需要备用号才用
`azimuthctl auth bind --pool primary backup --target cli:local`。
可选 `account_policy` 支持同号有界排队（默认 `queue`）、忙时立即跳过
（`skip_busy`）、拒绝原生刷新文件跨路由共享（`exclusive`），以及
`ordered`／`sticky_until_error` 与 `account_first`／`model_first`。
例如用 `purpose_overrides.fast_role.contention: skip_busy` 避免快分类被长回合挡住；
按用途覆盖不会扩大账号授权。详见 [本地切换配置](../INSTALL.md#optional-local-switching-policy)。

[安装和选择模型来源](../INSTALL.md)

[English](quickstart.md) · [中文文档目录](README.zh.md)

[让 AI Agent 安装并对齐](../INSTALL.md#install-with-your-ai-agent)

## 1. 跑一次离线对话

准备 Python 3.11+，在可写目录执行下方命令。备用方式：从 [GitHub Releases](https://github.com/iceglint/azimuthd/releases) 安装 wheel，或克隆仓库后在源码目录运行 `python -m pip install .`。

```sh
python -m pip install azimuthd
azimuthctl init --data-dir ./demo --dry-run --json
azimuthctl init --data-dir ./demo
azimuthctl doctor --config ./demo/config.json
azimuthctl chat --config ./demo/config.json --once "ping" --json
```

JSON 结果包含回复文本、回合 ID、交付 ID 和已确认的终端回执。初始化会将数据目录权限设为 0700，配置文件权限设为 0600。默认在 `$AZIMUTH_DATA_DIR` 或 `./cortex-data` 下保存数据和工作区，并启用 Mock 路由与默认策略包。

API 未启动时，doctor 给出警告；API 能响应但自报故障时，doctor 返回错误。复用非默认位置的配置可设置 `AZIMUTH_CONFIG`。`--force` 会替换生成的路由与配置，先检查或备份本地改动。`--enable-dreaming` 只生成空任务列表，配置并调用任务前不会运行。

容器方式：`docker compose run --build --rm chat` 运行同样的离线对话；`docker compose up --build -d --wait cortex` 只启动本地 Core/Mock，不启动 IM 监听。API 默认绑定容器回环地址，不向宿主发布端口；该入口不启动托管路由器、工作进程或故障处理桥。API 和演示对话各有发件队列消费者，应使用不同的存储。

## 选择场景并托管启动

`azimuthctl init --preset …` 支持个人工作台（`personal`）、协作与轻聊室
（`collaboration`）、重度记忆公开群（`community`）、同类服务公开群（`fleet`）和
前后台双层工作台（`frontback`）。QQ 承载需要硬隔离的公开前台，Slack 可作
个人工作台、协作室或双层部署的后台。参见[完整参数和命令示例](quickstart.md#3-add-a-real-im-adapter)。

首次接通真实 IM，按三步验收：

1. **配置就绪：**用 `azimuthctl doctor --config ./cortex-data/config.json`。
   离线的 `ok: true` 不代表服务已启动；若 `ready_for_live: false`，按
   `setup_issues` 和 `live_next_step` 处理缺项或启动组件。
2. **平台已连：**用 `azimuthctl up --config ./cortex-data/config.json`，确认
   OneBot 正向 WebSocket 或 Slack Socket Mode 显示已连接；仅有进程或心跳不算接通。
3. **首条目标回执：**在绑定群或频道发 `!help`（QQ 公开群先 @ 机器人），
   看原位置收到回复，再试一个正常任务。启动不会自动向群发信。

`up --plan` 只显示计划；`up` 是前台联调编排器，子进程退出不会自动拉起。
生产长期运行请用配置了 `Restart=on-failure` 的 systemd 单元。
可选图片渲染器缺失时，回复仍以可读文本送出。


## 2. 使用 DSH 代替 Mock

终端插件可用 `dsh plugin --profile tui add dsh-plugin-azimuthd` 安装；离线备用包见 [DSH 插件指南](dsh-plugin.zh.md)。

先安装 DSH。默认 DSH 在后台无头运行，必须设置 `DEEPSEEK_API_KEY`，
只登录网页不够。把密钥设在运行 Azimuthd 的环境中；作为服务运行时，
也可写入权限为 0600 的 `deepseek.env`，并通过 `config.json` 的
`deepseek_api_key_file` 指定路径。然后创建独立状态目录：

```sh
azimuthctl init --data-dir ./dsh-demo --dsh-executable "$(command -v dsh)"
azimuthctl doctor --config ./dsh-demo/config.json
azimuthctl chat --config ./dsh-demo/config.json --harness dsh --once "Say hello"
```

最后一条会通过 DSH 调用已配置的模型服务，不是离线 Mock，可能产生模型用量。本机所有者的终端属于可信入口；请选择你确实要让 DSH 访问的工作区。另见 [DSH 插件指南](dsh-plugin.zh.md)。

托管 IM 支持 DSH、OpenAI Codex、AGY 和 Claude Code。另见[自定义端点](custom-providers.zh.md)
与[语音配置](voice.zh.md)。

**WSL2：** SQLite 和 Unix socket 的状态目录请放在 Linux 文件系统
（如 `~/azimuthd-data`），避开 `/mnt/*`。Windows 11 22H2 及以上可在
`%USERPROFILE%/.wslconfig` 的 `[wsl2]` 段设置
`networkingMode=mirrored`，通过 `127.0.0.1` 访问 Windows 侧 OneBot 桥；
使用默认 NAT 时改用 Windows 主机 IP。
参见 [Microsoft WSL 网络文档](https://learn.microsoft.com/windows/wsl/networking)。

## 3. 添加真实 IM 适配器

`azimuthctl init --platform slack` 或 `--platform qq` 可用命令行参数生成选定场景和绑定。它不会替你注册机器人或生成平台令牌。补好凭据后，先用 `doctor` 看状态，再用 `up` 启动。离线 Mock 与运行中的 IM 实例应使用不同的状态目录。

- **Slack：**安装 `azimuthd[slack]`，按 [Socket Mode 清单和独立部署指南](../deploy/standalone/README.zh.md) 创建应用，并绑定明确选定的频道和工作区。托管服务与监听器布局参照[部署示例](../deploy/azimuthd)。
- **QQ / OneBot v11：**安装 `azimuthd[qq]`，按 [QQ 适配器指南](qq-adapter.zh.md) 配置桥接、监听和各群路由。

按适配器要求配置凭据文件。Compose 可以把部分宿主环境变量传给容器，但仅设置变量不会完成适配器配置或启动其进程。

## 包更新

新建配置可用 `azimuthctl init --auto-update`；已有配置可执行
`azimuthctl update --enable`，或在 `config.json` 顶层写
`"auto_update": true`。缺省、`false` 和 `"notify"` 都默认只提醒，不自动装。
要连提醒也关闭，设 `{"enabled": false, "notify": false}`。进阶示例：

```json
{
  "auto_update": {
    "enabled": true,
    "scope": "minor",
    "check_interval_hours": 6,
    "restart_policy": "idle",
    "sync_dsh_plugin": true
  }
}
```

`stable` 跟随全部新版正式版；`minor` 不跨大版本；`patch` 只跟同一小版本
的修订。跳过预发布和 PyPI 已撤回的版本。自动检查周期 1–168 小时，默认 6 小时；
doctor 提醒默认缓存 24 小时，注册表探测最长 2 秒。`azimuthctl update --status`
只读状态，`--check` 刷新检查，`--dry-run` 预览，裸 `azimuthctl update` 请求
立即安装。`--version <版本> --force` 重新尝试范围内已失败的版本。`--disable`
关安装和提醒，`--notify` 恢复仅提醒。

支持 `uv tool`、`pipx` 和可写虚拟环境；Git／editable、容器、系统托管 Python
和只读环境不改包。升级等执行与发送空闲，在线备份 SQLite，并启动新进程验真。
失败会尝试回滚并记录失败版本，后续不会自动重复试装。设 `restart_policy: "idle"`
后，可识别的 systemd 服务或本地显式配置的动作可在验真后重启，前台进程请手动
重启。重启动作在前台执行到交接完成，不要另起后台后提前返回。venv 会预先
保全受影响包的旧版 wheel；镜像必须仍提供相应版本。

镜像可设 `pypi_index_url`（环境变量 `AZIMUTHD_PYPI_URL` 优先）：填 PyPI 根
地址或 `/simple` 地址，但要同时提供 `/pypi/azimuthd/json`；npm 填
`npm_registry_url`（环境变量 `AZIMUTHD_NPM_REGISTRY_URL` 优先）的 origin。
`restart_command`（参数数组）、`systemd_units`、`dsh_profiles` 和注册表地址
仅在本地配置修改。`AZIMUTHD_NO_AUTO_UPDATE=1` 或 `CI=true` 停安装和重启；
`AZIMUTHD_NO_UPDATE_CHECK=1` 停版本网络探测。

Slack／QQ：`!update status` 看状态，`!update check` 即时检查。owner 可发
`!update on`、`off`、`notify`、`every 6h`（或 `every 3d`）、
`scope stable|minor|patch`、`restart idle|manual`、`dsh on|off` 或
`now`；立即更新要等回执送达才启动。公开群不可查，半公开群不返回安装细节。
QQ 同时识别 `/update` 和 `！update`。Slack 原生 `/update` 需采用配套 app
manifest（已有 app 重授权 `commands` scope），结果发到发起频道。
`azimuth-task update-status --json` 按当前任务租约只读。

### 聊天里自助上手

连接后先发 !help（或 !h），不用登录模型也能看速览。用 !help commands
查命令、!help models 查模型、!help integrate 查如何接入自己的流程。
也可以直接问助手；它会查询本实例，给出可复制的命令，不会代你切换。

!m 查看模型；目录开放时用 !m list。具备切换权限时，用
!m HARNESS/MODEL 指定引擎和模型，例如目录里确有该项时可用
!m dsh/deepseek-v4-pro。Slack 更改之后新建线程的默认模型；
QQ 直接发命令会修改群默认，跟随群设置的持久对话从下一轮起生效；
已单独指定模型的对话不变。私域引用旧对话执行时只切换该对话。想调整表达
习惯可发 !calibrate，见[校准说明](audience-calibration.md)。

## 配置模型与路由

私域 QQ 默认是协调工作台，可以直接问「哪些活在跑」「把过程发成一张卡」。
配置 QQ owner 后可用聊天预览并确认加群、改模式；公开社群用
`access: "public"` 与 `preset: "az_like"`。见 [QQ 接入指南](qq-adapter.zh.md)。

`routes.json` 决定 Slack 新线程、QQ 新会话的默认模型。直接编辑路由不会改写已有会话的绑定；
未锁定的会话只在 harness 和 provider 均不变时跟随角色升级。`default` 模型 ID
表示交给 harness 自己选择原生默认。

- `azimuthctl init --harness codex --model MODEL --effort medium` 初始化默认角色。
- `azimuthctl models status` 查看角色、解析结果和本地可用性证据；
  `azimuthctl models list --live` 查询实际模型目录。
- `azimuthctl models set-role worker codex/MODEL` 修改角色；
  `azimuthctl route show slack:CHANNEL` 查看各层配置及最终来源。
- `azimuthctl route set-model slack:CHANNEL role:worker` 绑定角色；`reset` 恢复继承。
- `azimuthctl qq groups` 查看网关可见群；`azimuthctl qq add-group 123456 --access private --authorized-sender 234567`
  登记群。先在 `providers.qq.bot_user_id` 设置机器人账号；使用非默认网关时设置 `base_url`。
  未显式指定隔离路径的公开群使用 `data_dir/public/GROUP/` 下各自的工作区和模型家目录。

上述命令可用 `--config PATH` 指定实例。已有部署先运行
`azimuthctl route migrate-legacy --config PATH --output candidate.json --audit-report audit.json`，
逐项查看模型差异和公开群路径变化。省略 `--apply` 时只写候选与报告，不修改现网路由或旧数据库。
候选会保留已有部署字段，不应公开分享。
