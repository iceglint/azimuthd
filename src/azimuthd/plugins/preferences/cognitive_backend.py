"""Compatibility view of one selected, versioned preference registry."""
import json
from pathlib import Path
import stat
import time

from azimuthd.core.cognition.state.cognitive_store import CognitiveStore, encode, record_revision
from azimuthd.core.authority.grants.files import atomic_write_json


def marker(source):
    p = Path(source).resolve()
    return p.with_name(p.name + '.backend')


def selected(source):
    pointer = marker(source)
    try:
        pointer.lstat()
    except FileNotFoundError:
        return None
    CognitiveStore._check(pointer, 0o600, stat.S_ISREG)
    cfg = json.loads(pointer.read_text())
    return CognitiveStore(cfg['state_dir'], cfg.get('namespace', 'memory'))


def _read(db, source):
    row = db.execute("""SELECT p.hot,p.cold,p.audit FROM preference_head h
        JOIN preference_imports p USING(generation) WHERE h.source=?""",
                     (str(Path(source).resolve()),)).fetchone()
    if row is None:
        raise ValueError('cognitive preference registry unavailable')
    return tuple(json.loads(s) for s in row)


def read(source):
    if store := selected(source):
        with store.connect() as db:
            return _read(db, source)
    return None


def write_bundle(db, source, hot, cold, rows, *, mode):
    from azimuthd.plugins.preferences.cold_ledger import _entries, rule_key
    source = str(Path(source).resolve())
    old = db.execute('SELECT generation FROM preference_head WHERE source=?', (source,)).fetchone()
    generation = record_revision(db, 'profile-registry', mode, 'profile registry change',
                                 inverse={'generation': old[0]} if old else None)
    db.execute('INSERT INTO preference_imports VALUES (?,?,?,?,?,?)',
               (generation, source, hot['revision'], encode(hot), encode(cold), encode(rows)))
    db.execute("""INSERT INTO preference_head VALUES (?,?)
       ON CONFLICT(source) DO UPDATE SET generation=excluded.generation""", (source, generation))
    # These normalized rules are a transactional index of the compatibility view.
    # Keep the opaque compatibility fields in the snapshot, not in prompt rows.
    previous = [r[0] for r in db.execute('SELECT rule_id FROM rules_hot WHERE kind=?', (source,))]
    for key in previous:
        db.execute('DELETE FROM rules_cold WHERE rule_id=?', (key,))
        db.execute('DELETE FROM rule_evidence WHERE rule_id=?', (key,))
    db.execute('DELETE FROM rules_hot WHERE kind=?', (source,))
    for scope, target, block in ((s, t, b) for s, t, blocks in _entries(hot) for b in blocks):
        key = rule_key(scope, target, block['id'])
        ident = encode((source, key))
        audience = block.get('audience', 'owner')
        db.execute('INSERT INTO rules_hot VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                   (ident, scope, target, encode(audience), source, 0, 'active', block['id'],
                    block.get('summary', ''), block['text'], encode(block.get('tags', [])),
                    hot['revision'], time.time()))
        card = cold.get('cards', {}).get(key, {})
        db.execute('INSERT INTO rules_cold VALUES (?,?,?,?,?,?,?,?,?)',
                   (ident, card.get('invariant_text'), card.get('boundary_text'),
                    card.get('default_action_text'), encode(card.get('exceptions', [])),
                    encode(card.get('falsifiers', [])), encode(card), encode(block.get('sources', [])), time.time()))
    for key, value in hot.get('rule_history', {}).items():
        if value.get('removed'):
            ident = encode((source, key))
            db.execute('INSERT OR IGNORE INTO negative_guards VALUES (?,?,?,?,?,?,?)',
                       (ident, source, 'preference', key, None, generation, 1))


def update(source, mutate, *, mode):
    store = selected(source)
    if store is None:
        raise ValueError('cognitive preference registry unavailable')
    with store.connect(write=True) as db:
        hot, cold, rows = _read(db, source)
        result = mutate(hot, cold, rows)
        write_bundle(db, source, hot, cold, rows, mode=mode)
        return result


def migrate(source, state_dir, mode, *, namespace='memory'):
    from azimuthd.plugins.preferences import profiles
    from azimuthd.plugins.preferences.cold_ledger import ProfileLedger, historical_lock, config_lock
    source = Path(source).resolve()
    state_dir = Path(state_dir).resolve()
    ledger = ProfileLedger(source)
    with historical_lock(source), config_lock(source), config_lock(ledger.cold_path):
        if selected(source):
            raise ValueError('cognitive preference registry already selected')
        hot, cold, _, rows = ledger._read_locked(recover=False)
        if mode == 'dry-run':
            return {'visible_revision': hot['revision'], 'cold_cards': len(cold.get('cards', {})), 'selected': False}
        store = CognitiveStore(state_dir, namespace)
        store.initialize()
        with store.connect(write=True) as db:
            write_bundle(db, source, hot, cold, rows, mode='migration')
            imported = _read(db, source)
            diffs = sum(a != b for a, b in zip((hot, cold, rows), imported))
            for channel, record in hot['profiles'].items():
                diffs += profiles._compose(hot, channel, record) != profiles._compose(
                    imported[0], channel, imported[0]['profiles'][channel])
            if diffs:
                raise ValueError('nonzero shadow_diff')
        if mode == 'cutover':
            # Only a private pointer flips; the revision matched above does not change.
            atomic_write_json(marker(source), {'state_dir': str(state_dir), 'namespace': namespace}, mode=0o600)
        return {'visible_revision': hot['revision'], 'shadow_diff': diffs, 'selected': mode == 'cutover'}


def rollback(source, revision):
    from copy import deepcopy
    from azimuthd.plugins.preferences.cold_ledger import ProfileLedger, historical_lock, config_lock, _preserve_revocations
    ledger = ProfileLedger(Path(source))
    with historical_lock(ledger.path), config_lock(ledger.path), config_lock(ledger.cold_path):
        store = selected(source)
        if store is None:
            raise ValueError('cognitive preference registry unavailable')
        with store.connect(write=True) as db:
            hot, cold, rows = _read(db, source)
            old = db.execute("""SELECT hot,cold FROM preference_imports WHERE source=? AND revision=?
                ORDER BY generation DESC LIMIT 1""", (str(ledger.path), revision)).fetchone()
            if old is None or revision >= hot['revision']:
                raise ValueError('choose an earlier preference revision')
            restored, restored_cold = map(json.loads, old)
            _preserve_revocations(restored, restored_cold, deepcopy(hot), deepcopy(cold))
            restored['revision'] = restored_cold['hot_revision'] = hot['revision'] + 1
            rows.append({'action': 'rollback', 'revision': restored['revision'], 'to_revision': revision,
                         'whole_store': True})
            write_bundle(db, source, restored, restored_cold, rows, mode='rollback')
            return {'visible_revision': restored['revision'], 'from_revision': revision}


def verify_background_evidence(qa, core, op):
    """An offline preference edit needs a real scoped QA user anchor."""
    from azimuthd.core.cognition.state.cognitive_store import digest, readonly
    from azimuthd.core.cognition.state.cognitive_evidence import QA, verified_author

    proof = op.get('qa_evidence')
    if (not isinstance(proof, dict) or not {'event_id', 'text_revision', 'speaker', 'platform',
                                         'channel', 'excerpt', 'excerpt_hash'} <= proof.keys()
            or not isinstance(proof['excerpt'], str) or not proof['excerpt'].strip()
            or digest(proof['excerpt']) != proof['excerpt_hash']):
        raise ValueError('missing verified QA evidence')
    with readonly(qa) as db, readonly(core) as source:
        row = db.execute(QA + ' AND e.event_id=?',
                         (proof['platform'], proof['channel'], proof['event_id'])).fetchone()
        if (row is None or row['text_revision'] != proof['text_revision']
                or not verified_author(source, row, proof['platform'], proof['channel'],
                                       proof['speaker'], proof['excerpt'], action='preferences.learn')):
            raise ValueError('invalid QA evidence')
    if op.get('scope') != 'channel' or op.get('target') != proof['channel']:
        # One domain's original quote does not authorize publishing to a tag
        # or other domain. Promote an independently authorized desourced value
        # through an explicit preference edit, not from raw private evidence.
        raise ValueError('QA evidence does not authorize this preference audience')
    if op.get('hot_text') and op['hot_text'].strip() != proof['excerpt']:
        raise ValueError('visible preference text must match verified author excerpt')
    if (summary := (op.get('projection') or {}).get('summary')) and summary not in proof['excerpt']:
        raise ValueError('visible preference summary must come from verified author excerpt')
    if any(sub.get('scope') != 'channel' or sub.get('target') != proof['channel']
           for sub in op.get('subsumed_blocks', ())):
        raise ValueError('QA evidence does not authorize removal outside this preference audience')
