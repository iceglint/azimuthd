"""SQLite custody for the optional standalone QQ Gateway."""
from contextlib import closing, contextmanager
import json
import os
import sqlite3
import stat
import time


class Inbox:
    def __init__(self, directory):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = directory.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o700):
            raise ValueError("Gateway data directory must be owned by the service user and have mode 0700")
        self.path = directory / "gateway.sqlite3"
        fd = os.open(self.path, os.O_CREAT | os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600):
                raise ValueError("Gateway database must be an owned regular file with mode 0600")
        finally:
            os.close(fd)
        with self.db() as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS messages (
                    position INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat TEXT NOT NULL, mid TEXT NOT NULL, timestamp REAL NOT NULL,
                    archive INTEGER NOT NULL, body TEXT NOT NULL, UNIQUE(chat,mid)
                );
                CREATE INDEX IF NOT EXISTS queue ON messages(chat,archive,position);
                CREATE INDEX IF NOT EXISTS history ON messages(chat,timestamp,position);
                CREATE INDEX IF NOT EXISTS message_chat ON messages(mid,chat);
                CREATE TABLE IF NOT EXISTS consumers (
                    id TEXT PRIMARY KEY, chat TEXT NOT NULL, channel TEXT NOT NULL,
                    filters TEXT NOT NULL, cursor INTEGER NOT NULL DEFAULT 0,
                    pending INTEGER REFERENCES messages(position),
                    last_ack INTEGER REFERENCES messages(position)
                );
                CREATE TABLE IF NOT EXISTS groups (id TEXT PRIMARY KEY, body TEXT NOT NULL);
            """)

    @contextmanager
    def db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db

    def record(self, row, *, archive):
        with self.db(write=True) as db:
            current = db.execute("SELECT archive FROM messages WHERE chat=? AND mid=?",
                                 (row["chat_id"], row["message_id"])).fetchone()
            if current and (archive or not current["archive"]):
                return "duplicate"
            if current:
                # An archive may predate an independently delivered live event.
                # A new position makes the promotion visible even past the old cursor.
                db.execute("DELETE FROM messages WHERE chat=? AND mid=?",
                           (row["chat_id"], row["message_id"]))
            db.execute("INSERT INTO messages(chat,mid,timestamp,archive,body) VALUES(?,?,?,?,?)",
                       (row["chat_id"], row["message_id"], row.get("timestamp", time.time()),
                        int(archive), json.dumps(row, ensure_ascii=False)))
            return "recorded"

    def message(self, chat, mid):
        with self.db() as db:
            row = db.execute("SELECT body FROM messages WHERE chat=? AND mid=?", (chat, mid)).fetchone()
            return json.loads(row["body"]) if row else None

    def message_chats(self, mid):
        with self.db() as db:
            return [row["chat"] for row in db.execute(
                "SELECT chat FROM messages WHERE mid=? LIMIT 2", (mid,))]

    def history(self, chat, limit, offset=0, since=None, until=None, *, before_mid=None):
        where, args = ["chat=?"], [chat]
        for bound, op in ((since, ">="), (until, "<=")):
            if bound is not None:
                where.append(f"timestamp{op}?")
                args.append(bound)
        if before_mid is not None:
            where.append("(timestamp,position)<(SELECT timestamp,position FROM messages WHERE chat=? AND mid=?)")
            args.extend((chat, before_mid))
        with self.db() as db:
            rows = db.execute(f"SELECT body FROM messages WHERE {' AND '.join(where)} "
                              "ORDER BY timestamp DESC,position DESC LIMIT ? OFFSET ?", (*args, limit, offset))
            return [json.loads(row["body"]) for row in rows]

    def groups(self, refresh=None):
        with self.db(write=refresh is not None) as db:
            if refresh is not None:
                db.execute("DELETE FROM groups")
                db.executemany("INSERT INTO groups VALUES(?,?)",
                               [(key, json.dumps(row, ensure_ascii=False)) for key, row in refresh.items()])
            return {row["id"]: json.loads(row["body"]) for row in db.execute("SELECT * FROM groups")}

    def subscribe(self, identity, chat, channel, filters):
        with self.db(write=True) as db:
            db.execute("INSERT OR IGNORE INTO consumers(id,chat,channel,filters) VALUES(?,?,?,?)",
                       (identity, chat, channel, filters))
            row = db.execute("SELECT chat,channel,filters FROM consumers WHERE id=?", (identity,)).fetchone()
            if (row["chat"], row["channel"]) != (chat, channel):
                return False
            if row["filters"] != filters:
                # A previously offered position remains in custody until ACK;
                # the new filter starts at the existing scan watermark.
                db.execute("UPDATE consumers SET filters=? WHERE id=?", (filters, identity))
            return True

    def poll(self, identity, *, groups=None, bot=None):
        with self.db(write=True) as db:
            consumer = db.execute("SELECT * FROM consumers WHERE id=?", (identity,)).fetchone()
            if consumer is None:
                raise KeyError(identity)
            if consumer["pending"] is not None:
                row = db.execute("SELECT * FROM messages WHERE position=?", (consumer["pending"],)).fetchone()
                return row["position"], json.loads(row["body"])
            filters = json.loads(consumer["filters"])
            cursor = consumer["cursor"]
            for row in db.execute("SELECT * FROM messages WHERE chat=? AND archive=0 AND position>? ORDER BY position",
                                  (consumer["chat"], cursor)):
                message = json.loads(row["body"])
                route = (groups or {}).get(consumer["chat"], {})
                window = route.get("reply_window", 0)
                if matches(message, filters) or (
                    bot and window > 0 and "at" in filters[0] and bot in filters[1]
                    and self._recent_bot_quote(db, message, bot, window)
                ):
                    db.execute("UPDATE consumers SET cursor=?,pending=? WHERE id=?", (cursor, row["position"], identity))
                    return row["position"], message
                cursor = row["position"]
            if cursor != consumer["cursor"]:
                db.execute("UPDATE consumers SET cursor=? WHERE id=?", (cursor, identity))
            return None

    @staticmethod
    def _recent_bot_quote(db, message, bot, window):
        mid = message["metadata"].get("reply_to")
        if not isinstance(mid, str) or not mid:
            return False
        quoted = db.execute("SELECT timestamp,body FROM messages WHERE chat=? AND mid=?",
                            (message["chat_id"], mid)).fetchone()
        return (quoted is not None
                and -1 <= message["timestamp"] - quoted["timestamp"] <= window
                and json.loads(quoted["body"]).get("sender_id") == bot)

    def ack(self, identity, position, mid):
        with self.db(write=True) as db:
            consumer = db.execute("SELECT * FROM consumers WHERE id=?", (identity,)).fetchone()
            if consumer is None:
                raise KeyError(identity)
            row = db.execute("SELECT mid FROM messages WHERE position=?", (position,)).fetchone()
            if row is None or row["mid"] != mid:
                return False
            if consumer["last_ack"] == position:
                return True
            if consumer["pending"] != position:
                return False
            db.execute("UPDATE consumers SET cursor=?,last_ack=?,pending=NULL WHERE id=?",
                       (position, position, identity))
            return True

    def checkpoints(self, identities):
        with self.db() as db:
            positions = {}
            for identity in identities:
                row = db.execute("SELECT last_ack FROM consumers WHERE id=?", (identity,)).fetchone()
                if row is None:
                    raise KeyError(identity)
                positions[identity] = row["last_ack"] or 0
            return positions


def matches(message, filters):
    from azimuthd.im.triggers import reply_trigger
    modes, actors, admins = filters
    if "all" in modes:
        return True
    meta = message["metadata"]
    sender = message.get("sender_id", "")
    mentioned = bool(set(actors).intersection(map(str, meta.get("at_list") or [])))
    admin = sender in admins or meta.get("sender_role") in {"owner", "admin"}
    return reply_trigger(mentioned=mentioned and ("at" in modes or ("admin_at" in modes and admin)))
