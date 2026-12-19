"""Observe the incident bridge's receiver boundary without a site SDK/database."""
from contextlib import contextmanager
from copy import deepcopy
from types import SimpleNamespace


class IncidentReceiver:
    def __init__(self):
        self.events = {}
        self.attempts = []
        self.recoveries = []
        self.lose_next_ack = False

    def emit(self, event):
        self.attempts.append(deepcopy(event))
        observation = event['observation']
        identifier, _ = self.events.setdefault(
            observation, (str(len(self.events) + 1), deepcopy(event)))
        if self.lose_next_ack:
            self.lose_next_ack = False
            raise OSError('receiver committed before bridge received acknowledgement')
        return identifier

    @property
    def received(self):
        return [event for _, event in self.events.values()]

    def open_store(self):
        return UnfoldedRecoveryStore(self.recoveries)


class UnfoldedRecoveryStore:
    """Record recovery writes for events not yet folded into any issue."""
    def __init__(self, recoveries):
        self.recoveries = recoveries
        self.db = SimpleNamespace(execute=self.find_issues)

    @contextmanager
    def transaction(self):
        yield

    def set_meta(self, key, value):
        self.recoveries.append((key, deepcopy(value)))

    def find_issues(self, query, identifiers):
        assert 'FROM folded_episodes' in query
        return SimpleNamespace(fetchall=list)

    def close(self):
        pass
