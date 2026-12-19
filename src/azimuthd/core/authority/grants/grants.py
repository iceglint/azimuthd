"""Historical schema migration only. Runtime authority belongs to signed turn grants."""
def install(store):
    db = store.db
    check = """CHECK(trust_lineage IS NULL OR trust_lineage IN ('owner','external')
                    OR (trust_lineage GLOB 'service:?*'
                        AND substr(trust_lineage,9) NOT GLOB '*[^a-zA-Z0-9._-]*'))"""
    db.execute(f'ALTER TABLE sessions ADD COLUMN trust_lineage TEXT {check}')
    db.execute(f'ALTER TABLE turns ADD COLUMN trust_lineage TEXT {check}')
    db.execute(f'ALTER TABLE inbox ADD COLUMN trust_lineage TEXT {check}')
    db.execute('ALTER TABLE turns ADD COLUMN owner_input INTEGER NOT NULL DEFAULT 0')
    db.execute('ALTER TABLE sessions ADD COLUMN authority_origin TEXT')
    db.execute('ALTER TABLE sessions ADD COLUMN authority_grant TEXT REFERENCES grants(grant_id)')
    db.execute('ALTER TABLE sessions ADD COLUMN authority_readonly INTEGER NOT NULL DEFAULT 0')
    db.execute('''CREATE TABLE grants (
        grant_id TEXT PRIMARY KEY, issuer_session_id TEXT NOT NULL REFERENCES sessions,
        issuer_turn_id TEXT NOT NULL, writer_session_id TEXT NOT NULL REFERENCES sessions,
        trust_lineage TEXT NOT NULL CHECK(trust_lineage='owner'),
        scope TEXT NOT NULL, summary TEXT NOT NULL, approvals TEXT NOT NULL DEFAULT '[]',
        rev INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL DEFAULT 'active'
            CHECK(status IN ('active','revoked'))
    )''')
    db.execute('''CREATE TABLE standing_grants (
        grant_id TEXT PRIMARY KEY, issuer_session_id TEXT NOT NULL REFERENCES sessions,
        issuer_turn_id TEXT NOT NULL, caller_service TEXT, scope TEXT NOT NULL, summary TEXT NOT NULL, approvals TEXT NOT NULL DEFAULT '[]',
        rev INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL DEFAULT 'active'
            CHECK(status IN ('active','revoked'))
    )''')
    db.execute('CREATE INDEX standing_grants_service ON standing_grants(caller_service,status)')
    db.execute('CREATE INDEX sessions_authority_grant ON sessions(authority_grant) WHERE authority_grant IS NOT NULL')
    # Pre-v18 history contains no captured task authority. Don't promote its
    # historical payload (or a later recipient identity) into a permission.
    db.execute("""UPDATE sessions SET trust_lineage='external' WHERE EXISTS
                  (SELECT 1 FROM turns WHERE turns.session_id=sessions.session_id)""")
