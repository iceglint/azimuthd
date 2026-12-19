"""Validated observation parameters and atomic, binding-local persistence."""
from dataclasses import asdict, dataclass
import json
import math
import os
from pathlib import Path
import tempfile


@dataclass(frozen=True)
class ActivityParameters:
    decay_seconds: float = 120.0
    heat_scale: float = 4.0
    max_rate_per_minute: float = 0.5

    def as_dict(self):
        return asdict(self)

    def updated(self, patch):
        limits = {'decay_seconds': (1, 86400), 'heat_scale': (.01, 1000000),
                  'max_rate_per_minute': (.001, 60)}
        if not isinstance(patch, dict) or not patch or patch.keys() - limits.keys():
            raise ValueError('provide one or more supported parameter fields')
        values = self.as_dict()
        for key, value in patch.items():
            lo, hi = limits[key]
            if (type(value) not in (int, float) or not math.isfinite(value)
                    or not lo <= value <= hi):
                raise ValueError(f'{key} must be a finite number in [{lo}, {hi}]')
            values[key] = float(value)
        return ActivityParameters(**values)

    @classmethod
    def from_saved(cls, raw):
        if not isinstance(raw, dict) or raw.keys() != cls().as_dict().keys():
            raise ValueError('saved parameters must contain exactly all three fields')
        return cls().updated(raw)

    def sampler_args(self):
        return {'tau': self.decay_seconds, 'k': self.heat_scale,
                'rate': self.max_rate_per_minute / 60}


def save_parameters(path: Path, parameters: ActivityParameters):
    """No live state changes before replace succeeds. Parent is existing state dir."""
    from azimuthd.core.authority.grants.files import atomic_write_json
    atomic_write_json(path, parameters.as_dict(), indent=None, allow_nan=False)
