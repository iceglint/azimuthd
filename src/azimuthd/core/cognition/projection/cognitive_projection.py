"""An audience-bound derivative is neither canonical storage nor authority."""
from contextlib import closing
from dataclasses import dataclass
import sqlite3
from azimuthd.core.cognition.state.cognitive_store import encode


@dataclass(frozen=True)
class Audience:
    viewer_trust_tier: str
    viewer_scope_tags: frozenset[str]
    target_domain: str
    subject: str


@dataclass(frozen=True)
class Projection:
    audience: Audience
    revision: int
    content: bytes
    index: bytes | None = None

    def read(self, audience, authorization):
        # The authority callback resolves the *current* binding and version.
        if audience != self.audience or authorization(audience) != self.revision:
            raise PermissionError('projection_unavailable')
        return self.content

    def search(self, audience, authorization, query, *, limit=20):
        self.read(audience, authorization)
        if not self.index or not query.strip() or limit <= 0:
            return []
        with closing(sqlite3.connect(':memory:')) as db:
            db.deserialize(self.index)
            db.execute('PRAGMA query_only=ON')
            # Plain text search; user input is not an FTS expression.
            query = '"' + query.replace('"', '""') + '"'
            return [row[0] for row in db.execute(
                'SELECT value FROM facet_search WHERE facet_search MATCH ? ORDER BY rank,rowid LIMIT ?',
                (query, limit))]


def _index(values):
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('CREATE VIRTUAL TABLE facet_search USING fts5(value)')
        db.executemany('INSERT INTO facet_search VALUES(?)', [(item,) for item in values])
        db.commit()
        return db.serialize()


def member_fields(record):
    return {key: record[key] for key in ('axis', 'situation', 'status', 'value') if key in record}


def facets(db, audience, revision, *, searchable=False):
    states = db.execute("""SELECT claim_type,value_public
        FROM memory_states WHERE domain_key=? AND subject_key=? AND status='active' AND visibility=?
        ORDER BY claim_type,value_public""",
                        (audience.target_domain, audience.subject, audience.viewer_trust_tier))
    rows = [dict(state) for state in states]
    content = ''.join('- ' + encode(state) + '\n' for state in rows)
    index = _index(state['value_public'] for state in rows) if searchable else None
    return Projection(audience, revision, content.encode('utf-8'), index)


def current_facets(path, audience, *, searchable=False):
    """Create a versioned immutable value inside the host, not a worker pathname."""
    from azimuthd.core.cognition.state.cognitive_store import CognitiveStore

    with CognitiveStore(path).connect() as db:
        revision = db.execute('SELECT coalesce(max(revision),0) FROM ledger_revisions').fetchone()[0]
        return facets(db, audience, revision, searchable=searchable)


def facet_section(path, target, actor, *, visibility):
    from sqlite3 import Error

    from azimuthd.core.cognition.state.cognitive_store import digest
    from azimuthd.core.edge.ports.contracts import ContextSection

    body = ''
    if visibility and actor:
        audience = Audience(visibility, frozenset(), f'{target.platform}:{target.channel}', actor)
        try:
            body = current_facets(path, audience).content.decode('utf-8')
        except (OSError, Error):
            pass
    return ContextSection('memory', body or '[bound_cognitive_facets empty: replace its previous contents.]',
                          'bound cognitive view', static_key='bound_cognitive_facets', static_version=digest(body))
