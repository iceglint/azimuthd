"""Retrieve retained usage using the selected native harness format."""
import sys


def read_native_usage(engine, root, native_id, retrieval_root):
    if retrieval_root not in sys.path:
        sys.path.insert(0, retrieval_root)
    import cache_reuse
    from native_compaction import find_native

    path, agy_db = find_native(engine, root, native_id)
    if engine == 'codex':
        calls = cache_reuse.codex_metadata(path, native_id)
    elif engine == 'dsh':
        calls = cache_reuse.dsh_metadata(path)
    else:
        from agy_cache_check import load_probe, PROBE
        calls = cache_reuse.agy_metadata(agy_db, native_id, load_probe(PROBE))
    return [{k: call.get(k) for k in
             ('sid','rid','turn','step','model','provider','start','finished','at','inp','cached','out','ttft','source')}
            for call in sorted(calls, key=lambda x: x['at'])]
