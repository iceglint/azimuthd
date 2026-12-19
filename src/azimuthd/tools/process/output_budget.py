"""Shared optional record and output budget flags for local readers."""
import json
import sys


def add_budget(parser):
    parser.add_argument('--fields', choices=('minimal', 'standard', 'full'), default='full')
    parser.add_argument('--max-tokens', type=int)
    parser.add_argument('--no-sync', action='store_true', help='Never collect or repair data during this read')


class OutputBudget:
    def __init__(self, value, stream=None):
        if value is not None and value <= 0:
            raise ValueError('--max-tokens must be positive')
        self.remaining = value
        self.stream = sys.stdout if stream is None else stream

    def emit(self, value):
        line = json.dumps(value, ensure_ascii=False) + '\n'
        size = len(line.encode('utf-8'))
        if self.remaining is not None and size > self.remaining:
            return False
        if self.remaining is not None:
            self.remaining -= size
        self.stream.write(line)
        return True
