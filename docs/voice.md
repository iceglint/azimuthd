# Voice transcription

[简体中文](voice.zh.md)

Set `voice.provider` in the Azimuthd `config.json`. This is independent of the
text harness. With `auto` (default), the existing harness-based cloud order is
used, with local Whisper as the last fallback. An explicit provider uses only
that backend; in particular, `local-whisper` never sends the audio to a cloud
ASR. Use `disabled` to turn off turn-time transcription.

| Provider | Setup |
| --- | --- |
| `local-whisper` | Install `azimuthd[voice-local]` and prepare the model below |
| `deepseek` | Install `azimuthd[voice]` and set `DEEPSEEK_API_KEY` in the service environment or private `deepseek.env` |
| `codex` | Install `azimuthd[voice-realtime]`; install and sign in to Codex |
| `agy` | Install and sign in to AGY |

## Searchable recordings

Native audio remains the input for capable models, including follow-ups. By
default (`voice.archive: "on_demand"`) there is no automatic transcription.
To also transcribe retained user recordings in the background, including
older ones, set `{"voice":{"provider":"auto","archive":"eager"}}` or run:

```sh
azimuthctl voice setup --config ./demo/config.json --archive eager --write-config
azimuthctl voice check --config ./demo/config.json
```

Apply the host configuration on the next service start. To stop new work,
set `--archive on_demand` the same way. Existing results remain searchable.
Core reuses available transcripts, then uses only an eligible AGY consumer
login with AI credit overage disabled. This uses plan quota. Only auto/agy
are eligible; an explicit other provider or an isolated source is not
rerouted. The normal foreground provider chain is unchanged. Missing
sources, unavailable routes and quota failures retry with backoff. After a
transcription timeout, the next background attempt allows twice the normal
recording-based wait unless a timeout was explicitly configured. This does
not compound or change foreground timeouts. Silence is distinct from failure.
See [History](history.md) for search and revisions.

## Offline Whisper

```sh
python -m pip install 'azimuthd[voice-local]'
azimuthctl voice setup --config ./demo/config.json --provider local-whisper --model small --write-config
azimuthctl voice check --config ./demo/config.json --json
```

Use the equivalent extras on a local wheel if installing from a release.
Setup downloads `tiny`, `base`, or `small` once under `<data_dir>/voice-models/`.
Set `HF_ENDPOINT` before setup if you use a Hugging Face mirror. Omit
`--write-config` to print the snippet without changing configuration.
Transcription loads the prepared files offline, uses two CPU threads by
default, and can use system FFmpeg, installed `imageio-ffmpeg`, or PyAV.
Use `voice.local_model_dir` for an existing model and `voice.threads` to
choose the thread count. Without a new local model setting, the legacy
`voice_local_model` and `AZIMUTH_LOCAL_VOICE_MODEL` still work; the previous
`<state_dir>/slack/audio-models/small` directory is a fallback.

## Cloud ASR and QQ audio

For DeepSeek, set `{"voice":{"provider":"deepseek"}}` or run
`azimuthctl voice setup --config ./demo/config.json --provider deepseek --write-config`.
The check is local: it detects dependencies and credentials without calling
a cloud API or validating remote login.

The legacy Slack audio intake worker also needs FFmpeg for duration validation
(system FFmpeg or installed `imageio-ffmpeg`).

Configure the OneBot bridge to supply a decodable recording, such as WAV.
Raw QQ SILK is not generally decodable by PyAV or standard FFmpeg; convert it
at the bridge before passing it to Azimuthd.
