"""Tune warm-worker residency without changing admission or session limits."""
from dataclasses import dataclass


@dataclass(frozen=True)
class IdleRetirement:
    short_seconds: float = 75
    pressure_seconds: float = 120
    warm_workers: int = 10
    high_anon_bytes: int = 256 * 1024**2
    pool_pressure_ratio: float = .85

    def window(self, normal, *, idle_count, pool_ratio, anon_bytes, release_pending):
        if release_pending:
            window, reason = self.short_seconds, 'release_pending'
        elif anon_bytes >= self.high_anon_bytes:
            window, reason = self.short_seconds, 'high_anon'
        elif idle_count > self.warm_workers or pool_ratio >= self.pool_pressure_ratio:
            window, reason = self.pressure_seconds, 'pool_pressure'
        else:
            window, reason = normal, 'normal'
        return min(normal, window), reason
