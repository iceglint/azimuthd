"""Advertise optional calibration CLI and native typed control."""
import shlex

from azimuthd.core.edge.ports.contracts import CalibrationCommand
from azimuthd.core.capabilities.plugins.plugin_registry import Plugin, deferred


def calibration_hint(setup):
    opt = '--config ' + shlex.quote(str(setup.data / 'config.json'))
    setup.next_steps.append(f'Optional: azimuthctl calibrate {opt}')


PLUGIN = Plugin(
    cli=deferred('.cli', 'register', package=__package__),
    initialize=calibration_hint,
    controls={CalibrationCommand: deferred('.im_flow', 'control', package=__package__)},
    hooks={
        'calibration_allowed': deferred('.im_flow', 'calibration_allowed', package=__package__),
        'calibration_has_draft': deferred('.im_flow', 'has_draft', package=__package__),
        'calibration_is_cancel': deferred('.im_flow', 'is_cancel', package=__package__),
        'calibration_retire_draft': deferred('.im_flow', 'retire_draft', package=__package__),
    },
)
