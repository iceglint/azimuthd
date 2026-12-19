"""Install only a reference DreamEngine config; init never arms jobs."""
import shlex

from azimuthd.tools.process.config_guard import check_file, require_service_user

from azimuthd.core.capabilities.plugins.plugin_registry import Plugin, deferred


def options(parser):
    from azimuthd.plugins.dreaming.schema import PRESETS

    parser.add_argument('--enable-dreaming', action='store_true')
    parser.add_argument('--dream-preset', choices=('starter', *PRESETS))


def initialize(setup):
    args, data = setup.args, setup.data
    enabled = getattr(args, 'enable_dreaming', False)
    preset = getattr(args, 'dream_preset', None)
    if preset and not enabled:
        raise ValueError('--dream-preset requires --enable-dreaming')
    setup.results.update(dreaming_enabled=enabled, dreaming_config_path=None)
    if not enabled:
        return
    from azimuthd.plugins.dreaming.schema import preset_config

    dream = data / 'dreaming.json'
    setup.config['dreaming_config'] = setup.results['dreaming_config_path'] = str(dream)
    setup.files[dream] = preset_config(preset, core_db=data / 'core.sqlite3',
                                      workspace=setup.workspace, group_history=data / 'group-history.jsonl'
                                      ) if preset else {'jobs': []}
    if not preset:
        example = shlex.quote(str(data / 'dreaming.example.json'))
        workspace = shlex.quote(str(setup.workspace))
        setup.next_steps.append(f'azimuthctl dream init --preset starter --output {example} --workspace {workspace}')


def doctor(cfg, path, data):
    def inspect():
        if not cfg.get('dreaming_config'):
            return 'not configured (optional)'
        dream = path.parent / cfg['dreaming_config']
        check_file(dream, require_service_user(data))
        from azimuthd.plugins.dreaming.schema import DreamConfig

        return f'{len(DreamConfig.load(dream).jobs)} configured jobs'
    return {'dreaming_config': inspect}


PLUGIN = Plugin(cli=deferred('.cli', 'register', package=__package__), init_options=options, initialize=initialize, doctor=doctor)
