"""Frozen QA storage schema, independent of the Core ledger."""
SCHEMA = '''
CREATE TABLE meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
-- 初始键：schema_version='1', tokenizer_version='1', created_at_ms=...

CREATE TABLE conversations (
    conv_id              TEXT PRIMARY KEY,
    -- Core 托管会话：直接使用 core.sqlite3 的 session_id
    -- 外部导入会话：规范稳定键 'ext:' || source_kind || ':' || native_session_id
    origin               TEXT NOT NULL CHECK (origin IN ('core_im', 'core_surface', 'imported_harness')),
    source_kind          TEXT NOT NULL,
    -- core_im: 'slack' | 'qq' | 'feishu' | ...
    -- core_surface: 'surface' (或具体附着前端标识)
    -- imported_harness: 'codex' | 'claude' | 'opencode' | 'agy' | 'dsh' | ...
    trust_scope          TEXT NOT NULL CHECK (trust_scope IN ('owner_private', 'restricted')),
    channel_id           TEXT NOT NULL DEFAULT '',
    thread_id            TEXT NOT NULL DEFAULT '',
    profile_name         TEXT NOT NULL DEFAULT '',
    workspace            TEXT NOT NULL DEFAULT '',
    repo_key             TEXT NOT NULL DEFAULT '',
    title                TEXT NOT NULL DEFAULT '',
    native_session_id    TEXT NOT NULL DEFAULT '',
    source_locator       TEXT NOT NULL DEFAULT '',
    -- 不透明来源坐标（如 'claude:<sessionId>'），仅用于幂等续导与冷溯源，热路径永不解引用
    first_event_ts       INTEGER NOT NULL DEFAULT 0,   -- UTC epoch ms
    last_event_ts        INTEGER NOT NULL DEFAULT 0,   -- UTC epoch ms
    turn_count           INTEGER NOT NULL DEFAULT 0,
    io_bytes             INTEGER NOT NULL DEFAULT 0,
    first_user_preview   TEXT NOT NULL DEFAULT '',
    latest_final_preview TEXT NOT NULL DEFAULT '',
    created_at           INTEGER NOT NULL,             -- UTC epoch ms
    updated_at           INTEGER NOT NULL              -- UTC epoch ms
);

CREATE INDEX conv_scope_last   ON conversations(trust_scope, last_event_ts DESC);
CREATE INDEX conv_origin_kind  ON conversations(origin, source_kind, last_event_ts DESC);
CREATE INDEX conv_channel      ON conversations(channel_id, thread_id) WHERE channel_id != '';
CREATE INDEX conv_repo         ON conversations(repo_key, last_event_ts DESC) WHERE repo_key != '';
CREATE INDEX conv_native       ON conversations(native_session_id) WHERE native_session_id != '';

CREATE TABLE qa_events (
    event_id         INTEGER PRIMARY KEY AUTOINCREMENT, -- 即单调递增 ingested_seq(incremental sequence)
    conv_id          TEXT NOT NULL REFERENCES conversations(conv_id) ON DELETE CASCADE,
    source_event_key TEXT NOT NULL,
    -- Core 托管：'inbox:<item_id>' | 'turn:<turn_id>' | 'delivery:<delivery_id>'
    -- 外部导入：'ext:<native_msg_id_or_line_key>'
    turn_no          INTEGER NOT NULL DEFAULT 0,        -- 同会话 1-based 回合序号（同回合 user/final 共享，通过 (conv_id, turn_no) 配对；未绑回合为 0）
    kind             TEXT NOT NULL CHECK (kind IN ('user', 'final', 'c2c', 'display')),
    -- 外部 Harness 导入仅产生 'user' 与 'final'
    -- Core 托管额外区分 'c2c'（代理间任务/回传）与 'display'（显式多段报告/海报）
    input_modality   TEXT NOT NULL DEFAULT '' CHECK (input_modality IN ('text', 'voice', 'voice_asr', 'mixed', '')),
    -- kind='user' 确定性赋值：'text'（手打）| 'voice'（原生纯语音，默认纯懒不转写）| 'voice_asr'（存量/已转写纯语音兼容值）| 'mixed'（语音 + 同条用户手打文字）
    -- 外部 CLI 导入默认 'text'；kind IN ('final', 'c2c', 'display') 留空 ''
    actor            TEXT NOT NULL DEFAULT '',
    actor_role       TEXT NOT NULL DEFAULT '',          -- 'owner' | 'collaborator' | 'assistant' | 'system' | ''
    is_owner         INTEGER NOT NULL DEFAULT 0,
    c2c_provenance   TEXT NOT NULL DEFAULT '',          -- 'owner' | 'service' | 'collaborator' | ''
    harness          TEXT NOT NULL DEFAULT '',          -- 产出执行器（如 'codex' / 'agy' / 'claude' / 'opencode' / 'dsh'）
    model            TEXT NOT NULL DEFAULT '',          -- 产出模型标识（若可得）
    event_ts         INTEGER NOT NULL,                  -- 原始发生时间（UTC epoch ms，严禁被导入时间覆盖）
    event_ts_iso     TEXT NOT NULL,                     -- ISO-8601 UTC（毫秒精度，如 2026-12-13T00:28:35.000Z）
    ingested_at      INTEGER NOT NULL,                  -- 入库时间（UTC epoch ms）
    text             TEXT NOT NULL,                     -- 完整纯净 UTF-8 正文（原生纯语音未转写时留空 ''，严禁写失败/待转占位符）
    text_source      TEXT NOT NULL DEFAULT '',          -- '' | 'typed' | 'asr' | 'platform' | 'model_note'（按需补填时标明来源）
    text_revision    INTEGER NOT NULL DEFAULT 0,        -- 独立单调正文修订序号（默认 0；按需懒转写原位补填时递增，供消费者补读）
    attachments_json TEXT NOT NULL DEFAULT '[]',        -- 轻量附件元信息（持久原音频引用、文件名/MIME/类型、逐附件转写状态 none|ok|no_speech|failed），不内联二进制
    native_ref       TEXT NOT NULL DEFAULT '',          -- 可空冷溯源标记（热路径不读取）
    UNIQUE(conv_id, source_event_key)
);

CREATE INDEX events_conv_time  ON qa_events(conv_id, event_ts ASC, event_id ASC);
CREATE INDEX events_kind_time  ON qa_events(kind, event_ts DESC);
CREATE INDEX events_ts         ON qa_events(event_ts DESC);
CREATE INDEX events_owner_time ON qa_events(is_owner, kind, event_ts DESC);
CREATE VIRTUAL TABLE qa_fts USING fts5(
    title_tokens,
    user_tokens,
    final_tokens,
    aux_tokens,
    tokenize='unicode61',
    content='',
    contentless_delete=1
);
-- rowid 对齐 qa_events.event_id
-- 写入规则：
--   kind='user'           -> user_tokens = tokenize(text)（首条 user 同步写入 title_tokens）
--   kind='final'          -> final_tokens = tokenize(text)
--   kind IN ('c2c','display') -> aux_tokens = tokenize(text)
-- 默认 BM25 权重：title > user > final > aux（如 6.0 / 4.0 / 2.5 / 0.8）+ 时间衰减
-- --human-only 查询直接过滤 kind IN ('user', 'final')

CREATE TRIGGER qa_events_after_delete AFTER DELETE ON qa_events BEGIN
    DELETE FROM qa_fts WHERE rowid = OLD.event_id;
END;
CREATE TABLE projection_cursors (
    stream_name TEXT PRIMARY KEY, -- 'core_inbox' | 'core_turns' | 'core_deliveries'
    cursor_ts   REAL NOT NULL DEFAULT 0,
    cursor_id   TEXT NOT NULL DEFAULT '',
    updated_at  INTEGER NOT NULL
);

CREATE TABLE import_cursors (
    source_kind       TEXT NOT NULL,
    native_session_id TEXT NOT NULL,
    source_path       TEXT NOT NULL,
    conv_id           TEXT NOT NULL REFERENCES conversations(conv_id) ON DELETE CASCADE,
    cursor_json       TEXT NOT NULL DEFAULT '{}',
    -- 文本 JSONL: {"byte_offset": ..., "line_no": ..., "inode": ..., "mtime_ns": ..., "size": ...}
    -- OpenCode SQLite: {"last_seq": ..., "last_updated_ms": ..., "message_count": ...}
    -- DSH zstd: {"line_no": ..., "snapshot_name": ..., "mtime_ns": ..., "size": ...}
    imported_events   INTEGER NOT NULL DEFAULT 0,
    updated_at        INTEGER NOT NULL,
    PRIMARY KEY (source_kind, native_session_id)
);

CREATE TABLE managed_native_sessions (
    native_session_id TEXT PRIMARY KEY,
    conv_id           TEXT NOT NULL,
    first_seen_at     INTEGER NOT NULL
);
-- 永久登记所有曾由 Core 托管的 native_session_id；
-- 即使 core.sqlite3 满 30 天清理旧回合后，外部导入器仍可准确跳过托管会话，严防重复导入。
CREATE TABLE turn_numbers (
    turn_id TEXT PRIMARY KEY,
    conv_id TEXT NOT NULL REFERENCES conversations(conv_id),
    turn_no INTEGER NOT NULL,
    UNIQUE(conv_id, turn_no)
);
CREATE TABLE projection_pending (
    stream_name TEXT NOT NULL,
    source_id TEXT NOT NULL,
    PRIMARY KEY(stream_name, source_id)
);
CREATE TABLE projection_positions (
    stream_name TEXT PRIMARY KEY,
    source_rowid INTEGER NOT NULL,
    source_id TEXT NOT NULL
);
CREATE TABLE projection_confirmed (
    stream_name TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_ts REAL NOT NULL,
    PRIMARY KEY(stream_name, source_id)
);
CREATE TABLE retired_native_sessions (
    native_session_id TEXT PRIMARY KEY,
    retired_at INTEGER NOT NULL
);
'''
