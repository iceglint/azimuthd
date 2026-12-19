# 语音转写

[English](voice.md)

在 Azimuthd 的 `config.json` 中设置 `voice.provider`，不必更改文字
harness。默认 `auto` 保留原来的云端回退顺序，最后尝试本地 Whisper。
指定单个后端时不跨后端回退，所以 `local-whisper` 不会把语音送到云端。
`disabled` 关闭回合内转写。

| 后端 | 安装和准备 |
| --- | --- |
| `local-whisper` | 安装 `azimuthd[voice-local]`，按下面的命令准备模型 |
| `deepseek` | 安装 `azimuthd[voice]`，在服务环境或私有 `deepseek.env` 中设置 `DEEPSEEK_API_KEY` |
| `codex` | 安装 `azimuthd[voice-realtime]`，安装并登录 Codex |
| `agy` | 安装并登录 AGY |

## 可检索语音留档

原生模型首发和追加都直接听原音。默认 `voice.archive` 为 `on_demand`，不自动消耗额度。
启用 `{"voice":{"provider":"auto","archive":"eager"}}` 后，Core 还会在后台按原附件
补转写，包含已保留的历史录音。也可只改留档开关：

```sh
azimuthctl voice setup --config ./demo/config.json --archive eager --write-config
azimuthctl voice check --config ./demo/config.json
```

下次启动宿主服务时生效。同样写入 `--archive on_demand` 可关闭后续任务，已有转写仍可检索。
后台优先复用已有转写，只在 auto/agy 且来源允许时使用已登录的 AGY 个人订阅，
关闭额外 AI 点数消费。不会把指定其他后端或隔离来源的音频改投私域账号。
前台原有识别顺序不变。缺源、路由不可用和额度不足按退避重试，静音单独记录。
检索与正文修订见[历史说明](history.md)。

## 本地 Whisper

```sh
python -m pip install 'azimuthd[voice-local]'
azimuthctl voice setup --config ./demo/config.json --provider local-whisper --model small --write-config
azimuthctl voice check --config ./demo/config.json --json
```

如果从发布 wheel 安装，用同名 extra。首次准备会把 `tiny`、`base`
或 `small` 下载到 `<data_dir>/voice-models/`；用 Hugging Face 镜像时，
先设置 `HF_ENDPOINT`。省略 `--write-config` 时只打印配置片段，
不修改配置文件。转写时从本地加载，默认使用两个 CPU 线程，解码支持
系统 FFmpeg、已安装的 `imageio-ffmpeg` 或 PyAV。
已有模型可填 `voice.local_model_dir`，通过 `voice.threads` 调整线程数。
未设置新版模型字段时，仍兼容 `voice_local_model` 与
`AZIMUTH_LOCAL_VOICE_MODEL`，以及旧目录 `<state_dir>/slack/audio-models/small`。

## 云端 ASR 和 QQ 语音

DeepSeek 可设置 `{"voice":{"provider":"deepseek"}}`，也可运行
`azimuthctl voice setup --config ./demo/config.json --provider deepseek --write-config`。
`voice check` 只检查本地依赖、模型文件和凭据是否存在，不请求云端，也不验证远端登录。

旧版 Slack 音频接入 worker 仍需 FFmpeg 校验时长（系统 FFmpeg 或已装的 `imageio-ffmpeg`）。

QQ 建议让 OneBot 桥提供可解码的音频（例如 WAV）。原始 QQ SILK 一般不能用
PyAV 或标准 FFmpeg 直接解码，请先在桥侧转换。
