"""Content-addressed session prompts; activation is separate from schema rollout."""
from hashlib import sha256
import json


_REF = '_base_instructions_sha256'
_MIN_BYTES = 1024


def _extract(data):
    text = (data.get('config') or {}).get('base_instructions')
    if isinstance(text, str):
        encoded = text.encode('utf-8', errors='surrogatepass')
        if len(encoded) >= _MIN_BYTES:
            return sha256(encoded).hexdigest(), text
    return None


class SessionInstructions:
    def __init__(self, db):
        self.db = db

    def install(self):
        self.db.execute('CREATE TABLE IF NOT EXISTS instruction_blobs '
                        '(sha256 TEXT PRIMARY KEY, content TEXT NOT NULL) WITHOUT ROWID')
        self.db.execute('CREATE TABLE IF NOT EXISTS instruction_storage '
                        '(singleton INTEGER PRIMARY KEY CHECK(singleton=1), active INTEGER NOT NULL)')
        self.db.execute('INSERT OR IGNORE INTO instruction_storage VALUES(1,0)')

    def active(self):
        return bool(self.db.execute('SELECT active FROM instruction_storage').fetchone()[0])

    def _save(self, data, blob):
        digest, text = blob
        # JSON encoding preserves even historical escaped surrogate codepoints.
        self.db.execute('INSERT OR IGNORE INTO instruction_blobs VALUES(?,?)', (digest, json.dumps(text)))
        cfg = dict(data['config'])
        del cfg['base_instructions']
        cfg[_REF] = digest
        return {**data, 'config': cfg}

    def encode(self, data):
        """Caller holds the same write transaction as the session upsert."""
        cfg = data.get('config') or {}
        if 'base_instructions' not in cfg or not self.active():
            return data
        blob = _extract(data)
        return self._save(data, blob) if blob else data

    def decode(self, data, memo=None):
        cfg = data.get('config') or {}
        digest = cfg.get(_REF)
        if digest is None:
            return data
        if 'base_instructions' in cfg:
            # A legacy metadata writer may have reintroduced an inline value.
            text = cfg['base_instructions']
        elif memo is not None and digest in memo:
            text = memo[digest]
        else:
            row = self.db.execute('SELECT content FROM instruction_blobs WHERE sha256=?', (digest,)).fetchone()
            if row is None:
                raise ValueError('missing session instruction blob: ' + digest)
            text = json.loads(row[0])
            if memo is not None:
                memo[digest] = text
        cfg = {**cfg, 'base_instructions': text}
        del cfg[_REF]
        return {**data, 'config': cfg}

    def batch(self, store, after, *, limit=32, restore=False):
        """Read one bounded chunk outside the write lock; CAS each unchanged row."""
        rows = self.db.execute('SELECT rowid, data FROM sessions WHERE rowid>? ORDER BY rowid LIMIT ?',
                               (after, limit)).fetchall()
        candidates = []
        for rowid, raw in rows:
            data = json.loads(raw)
            if restore:
                if _REF in (data.get('config') or {}):
                    candidates.append((rowid, raw, self.decode(data), None))
            elif (blob := _extract(data)) is not None:
                candidates.append((rowid, raw, data, blob))
        changed = races = 0
        if candidates:
            with store.tx():
                if self.active() == restore:
                    raise ValueError('instruction storage mode changed during backfill')
                for rowid, raw, data, blob in candidates:
                    if blob:
                        data = self._save(data, blob)
                    count = self.db.execute(
                        'UPDATE sessions SET data=? WHERE rowid=? AND data=?',
                        (json.dumps(data, ensure_ascii=restore, separators=(',', ':')), rowid, raw)).rowcount
                    changed += count
                    races += 1 - count
        return (rows[-1][0] if rows else None), changed, races
