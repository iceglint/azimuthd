"""Generation-pinned session executors and cooperative checkout updates.

Import concrete modules explicitly: the bootstrap intentionally has no eager
imports before it acquires the checkout read lock.
"""
