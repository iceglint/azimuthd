"""Synthetic harness inputs and deterministic fallback backends for portable tests."""
from cortex.contracts import HarnessEvent, InputBox, InputItem, Part, Session, Target, TurnResult


def item(key, text='hello', kind='user'):
    return InputItem(key, kind, 'steer', (Part('text', text=text),))


def session(path='.', backend='codex', native=None, **config):
    return Session('s', Target('slack', 'private'), path, backend, native, config)


def box(*items):
    return InputBox('box', 'turn', 's', tuple(items or [item('initial')]))


class Backend:
    def __init__(self, name, calls, *, error=None, effects=False, output=False):
        self.name, self.calls, self.error = name, calls, error
        self.side_effects, self.output_seen = effects, output
        self.native_session_id = name + '-native'
        self.closed = False
        self.inputs = []

    async def run(self, current, incoming, emit):
        self.calls.append((self.name, current))
        self.inputs.append(incoming)
        if self.error:
            raise self.error
        await emit(HarnessEvent('started', native_session_id=self.native_session_id, data={'harness': self.name}))
        await emit(HarnessEvent('consumed', item_ids=tuple(i.item_id for i in incoming.items)))
        return TurnResult((Part('text', text=self.name + ' answer'),), native_session_id=self.native_session_id)

    async def export_context(self):
        return self.name + ' prior tool results'

    async def close(self):
        self.closed = True


async def discard(event):
    pass
