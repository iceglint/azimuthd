"""SQLite page reclamation shared by intake and its downstream stores."""
from contextlib import closing
from sqlite3 import Connection


def incremental_vacuum(db: Connection, *, max_pages: int | None = None) -> None:
    """Reclaim free pages after the caller commits its data changes."""
    def freelist() -> int:
        return db.execute('PRAGMA freelist_count').fetchone()[0]

    if max_pages == 0 or not freelist():
        return
    # One write transaction both stabilizes the page count and avoids doing a
    # separate WAL commit for every page on drivers that stop on zero-column rows.
    db.execute('BEGIN IMMEDIATE')
    with db:
        free = freelist()
        remaining = free if max_pages is None else min(free, max_pages)
        while remaining > 0:
            with closing(db.execute(f'PRAGMA incremental_vacuum({remaining})')) as cursor:
                cursor.fetchall()
            after = freelist()
            reclaimed = free - after
            if reclaimed <= 0:  # For example, a legacy database in auto_vacuum=NONE.
                break
            remaining -= reclaimed
            free = after
