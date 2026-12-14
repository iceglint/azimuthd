"""One cooperative nudge per turn, with separate no-progress evidence for interruption."""
from collections import deque
from dataclasses import asdict, dataclass
import json


DEFAULTS = dict(mode='steer', repeated=4, consecutive=8, context_percent=85,
                errors=6, warning_errors=2, interrupt_repeats=12)


def validate(config):
    if not isinstance(config, dict) or config.keys() - DEFAULTS.keys():
        raise ValueError('invalid worker_spin_guard')
    for key, value in config.items():
        if key == 'mode':
            if value not in ('off', 'observe', 'steer', 'steer_and_interrupt'):
                raise ValueError('invalid spin mode')
        elif type(value) is not int or value < (3 if key == 'interrupt_repeats' else 1):
            raise ValueError('invalid spin threshold')
    if config.get('context_percent', 0) > 100 or config.get('errors', 0) > 16:
        raise ValueError('invalid spin window')


@dataclass
class Metrics:
    step_count: int = 0
    tool_calls: int = 0
    tool_errors: int = 0
    consecutive_tool_errors: int = 0
    repeated_failure_streak: int = 0
    last_input_tokens: int = 0
    context_ratio: float | None = None
    spin_state: str = 'healthy'

    def summary(self):
        ratio = f'{self.context_ratio:.0%}' if self.context_ratio is not None else '?'
        return (f'steps={self.step_count} errors={self.tool_errors}/{self.tool_calls} '
                f'consecutive={self.consecutive_tool_errors} repeated={self.repeated_failure_streak} '
                f'context={self.last_input_tokens} ({ratio})')


def projection(turn):
    try:
        value = json.loads((turn or {}).get('context_decision') or '{}')
    except (TypeError, ValueError):
        return None
    return value.get('worker_spin_guard') if isinstance(value, dict) else None


class SpinGuard:
    def __init__(self):
        self.metrics = Metrics()
        self.history = deque(maxlen=16)
        self.ratios = deque(maxlen=16)
        self.total = self.signature = None
        self.attempted = self.accepted = self.requested = False
        self.exact = self.post_errors = 0
        self.mode = None

    def snapshot(self):
        return {**asdict(self.metrics), 'mode': self.mode, 'steered': self.accepted}

    def steered(self):
        self.attempted = True
        self.accepted = True
        self.exact = self.post_errors = 0
        self.metrics.spin_state = 'nudged'

    def feed(self, sample, config):
        cfg = DEFAULTS | config
        m = self.metrics
        if self.mode != cfg['mode']:
            self.mode = cfg['mode']
            self.exact = 0
        if self.mode == 'off':
            self.history.clear()
            self.ratios.clear()
            self.signature = None
            m.consecutive_tool_errors = m.repeated_failure_streak = self.post_errors = 0
            m.spin_state = 'healthy'
            return
        if 'tokens' in sample:
            tokens, window = sample['tokens'], sample.get('window')
            if type(tokens) is int and tokens >= 0:
                m.last_input_tokens = tokens
                m.context_ratio = tokens / window if type(window) is int and window > 0 else None
                if sample.get('total') is None or self.total != sample['total']:
                    m.step_count += 1
                    self.total = sample.get('total')
            return
        m.tool_calls += 1
        failed = sample.get('failed') is True
        self.history.append(failed)
        self.ratios.append(m.context_ratio or 0)
        if not failed:
            self.signature = None
            m.consecutive_tool_errors = m.repeated_failure_streak = self.exact = 0
            if not any(self.history):
                m.spin_state = 'healthy'
                self.post_errors = 0
            return
        m.tool_errors += 1
        m.consecutive_tool_errors += 1
        sig = sample.get('signature')
        same = sig is not None and sig == self.signature
        self.signature = sig
        m.repeated_failure_streak = m.repeated_failure_streak + 1 if same else int(sig is not None)
        if self.accepted and self.mode == 'steer_and_interrupt' and sample.get('exact') and sig is not None:
            self.exact = self.exact + 1 if same else 1
        else:
            self.exact = 0
        if self.attempted:
            self.post_errors += 1
        # Recent peak survives compaction; a brief burst in a productive turn
        # isn't enough unless consecutive or identical failures persist.
        dense = (m.tool_errors * 4 >= m.tool_calls and sum(self.history) >= cfg['errors'] and
                 (max(self.ratios) * 100 >= cfg['context_percent'] or
                  (sum(self.history) >= 8 and max(self.ratios) >= .5)))
        if self.accepted and self.post_errors >= cfg['warning_errors'] and sum(self.history) >= 5:
            dense = True
        if not (dense or m.consecutive_tool_errors >= cfg['consecutive']
                or m.repeated_failure_streak >= cfg['repeated']):
            return
        if self.mode == 'observe':
            m.spin_state = 'spinning'
        elif not self.attempted:
            return 'steer'
        elif self.post_errors >= cfg['warning_errors']:
            m.spin_state = 'spinning'
            if not self.requested and self.exact >= cfg['interrupt_repeats']:
                return 'interrupt'
            return 'warn'


class SpinMonitor:
    def __init__(self, turn_id, target, policy):
        self.turn_id, self.target, self.policy = turn_id, target, policy
        self.guard = SpinGuard()

    def settings(self):
        if not self.policy:
            return {}
        result = self.policy.explain(self.target)
        config = result['values'].get('worker_spin_guard', {})
        explicit = result['current'] and result['sources'].get('worker_spin_guard') == 'target'
        if not explicit and config.get('mode') == 'steer_and_interrupt':
            return {**config, 'mode': 'steer'}
        return config

    async def observe(self, harness, samples):
        cfg = self.settings()
        guard = self.guard
        action = None
        for sample in samples:
            decision = guard.feed(sample, cfg)
            if sample.get('failed') is False:
                action = None
            if decision in ('steer', 'interrupt'):
                action = decision
        control = getattr(harness, 'spin_control', None)
        if not action or not guard.metrics.consecutive_tool_errors:
            return
        if action == 'steer':
            guard.metrics.spin_state = 'spinning'
            if not control:
                return
            guard.attempted = True
        elif not control:
            return
        text = ('[spin-guard] ' + guard.metrics.summary() +
                '。停止盲目重试；原子落盘已验证进展和真实卡点，干净收口本回合释放队列，'
                '必要时回抛督导或用干净上下文续跑。')
        if action == 'interrupt':
            if guard.exact < cfg.get('interrupt_repeats', DEFAULTS['interrupt_repeats']):
                return
            guard.requested = True
        if await control(self.turn_id, action, text, lambda: self.settings() == cfg):
            if action == 'steer':
                guard.steered()
