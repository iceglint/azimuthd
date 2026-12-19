"""Inspect ASR prerequisites and prepare an offline model explicitly."""
import importlib.util
import os
from pathlib import Path
import shutil

from azimuthd.core.edge.ports import paths
from azimuthd.core.host.lifecycle.onboarding import _read, config_path, runtime_paths

from azimuthd.harnesses.voice.config import MODEL_SIZES, ffmpeg_executable, resolve_voice


def _config(args, *, optional=False):
    path = config_path(args.config)
    if optional and args.config is None and not path.exists():
        return path, {}
    cfg = _read(path)
    data, _, _ = runtime_paths(path, cfg)
    state = (path.parent / cfg.get('state_dir', data)).resolve()
    return path, {**cfg, 'data_dir': str(data), 'state_dir': str(state)}


def _available(name):
    return importlib.util.find_spec(name) is not None


def _deepseek_key(cfg):
    from azimuthd.core.runtime.turns.environment import load_env_value
    return bool(os.environ.get('DEEPSEEK_API_KEY', '').strip() or
                load_env_value(paths.resolve_deepseek_api_key_file(cfg), 'DEEPSEEK_API_KEY'))


def check(args):
    _, cfg = _config(args, optional=True)
    voice = resolve_voice(cfg)
    av = _available('av')
    whisper = _available('faster_whisper') and _available('numpy')
    model = all((voice.model_path / f).is_file() for f in ('config.json', 'model.bin'))
    key = _deepseek_key(cfg)
    codex = bool(shutil.which(paths.resolve_codex_executable(cfg)))
    realtime = _available('aiortc')
    agy = bool(shutil.which(paths.resolve_agy_executable(cfg)))
    backends = {
        'deepseek': dict(ready=av and key, api_key=key,
                         hint='Install azimuthd[voice] and set DEEPSEEK_API_KEY or deepseek.env.'),
        'local-whisper': dict(ready=whisper and av and model, dependencies=whisper,
                              model_ready=model, model_dir=str(voice.model_path),
                              hint='Install azimuthd[voice-local] and run azimuthctl voice setup --provider local-whisper.'),
        'codex': dict(ready=codex and av and realtime, executable=codex, aiortc=realtime,
                      hint='Install azimuthd[voice-realtime], install Codex and authenticate it.'),
        'agy': dict(ready=agy, executable=agy, hint='Install AGY and authenticate it.'),
    }
    ready = (any(v['ready'] for v in backends.values()) if voice.provider == 'auto' else
             voice.provider == 'disabled' or backends[voice.provider]['ready'])
    return dict(ok=ready, provider=voice.provider, archive=cfg.get('voice', {}).get('archive', 'on_demand'),
                backends=backends,
                pyav=av, ffmpeg=ffmpeg_executable(), checks='Local prerequisites only; no remote login or ASR call.')


def setup(args):
    path, cfg = _config(args, optional=not args.write_config)
    if args.write_config and not path.is_file():
        raise ValueError('initialize the configuration before using --write-config')
    updates = {'provider': args.provider} if args.provider else {}
    if getattr(args, 'archive', None):
        updates['archive'] = args.archive
    if args.provider == 'local-whisper':
        if not _available('faster_whisper'):
            raise ValueError("install 'azimuthd[voice-local]' before downloading a model")
        from faster_whisper.utils import download_model
        data = Path(args.data_dir or cfg.get('data_dir') or paths.resolve_state_dir()).expanduser().resolve()
        model = args.model or resolve_voice(cfg).local_model
        if model not in MODEL_SIZES:
            raise ValueError('choose --model tiny, base or small for a managed download')
        dest = data / 'voice-models' / model
        download_model(model, output_dir=str(dest))
        if not all((dest / f).is_file() for f in ('config.json', 'model.bin')):
            raise RuntimeError('model download did not produce a complete local model')
        updates.update(local_model=model, local_model_dir=str(dest))
    if args.write_config:
        from azimuthd.tools.process.atomic_config import write_json
        from azimuthd.tools.process.config_guard import check_file, config_lock, require_service_user
        with config_lock(path):
            check_file(path, require_service_user(path.parent))
            current = _read(path)
            current['voice'] = {**current.get('voice', {}), **updates}
            write_json(path, current)
    key = _deepseek_key(cfg) if args.provider == 'deepseek' else None
    return dict(ok=True, config_fragment={'voice': updates}, config_written=args.write_config,
                **({'api_key_ready': key, 'next_step': 'Set DEEPSEEK_API_KEY or deepseek.env, then run voice check.'}
                   if key is not None else {}))


def register(sub):
    parser = sub.add_parser('voice', help='Check and prepare speech transcription')
    commands = parser.add_subparsers(dest='voice_command', required=True)
    inspect = commands.add_parser('check', help='Check local voice prerequisites')
    prepare = commands.add_parser('setup', help='Prepare a voice backend and print its configuration')
    for command in (inspect, prepare):
        command.add_argument('--config', type=Path)
        command.add_argument('--json', action='store_true')
    inspect.set_defaults(handler=check)
    prepare.set_defaults(handler=setup)
    option = prepare.add_mutually_exclusive_group(required=True)
    option.add_argument('--provider', choices=('local-whisper', 'deepseek'))
    option.add_argument('--archive', choices=('on_demand', 'eager'),
                        help='Background transcription: off by default; eager includes history and uses plan quota')
    prepare.add_argument('--model', choices=MODEL_SIZES)
    prepare.add_argument('--data-dir', type=Path)
    prepare.add_argument('--write-config', action='store_true')
