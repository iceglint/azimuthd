-- One Core DB; original business keys retain their source namespace.
CREATE TABLE IF NOT EXISTS qq_scheduled_tasks (
    origin_source TEXT NOT NULL,
    plan_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    creator_id TEXT NOT NULL,
    -- Historical import provenance only; new schedules store an empty value.
    -- Ownership and dispatch must not depend on an execution backend.
    agent TEXT NOT NULL,
    state TEXT NOT NULL,
    active_version INTEGER,
    draft_version INTEGER,
    next_due_at REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY(origin_source,plan_id)
);
CREATE INDEX IF NOT EXISTS qq_idx_scheduled_tasks_due ON qq_scheduled_tasks(origin_source,state, next_due_at, plan_id);
CREATE TABLE IF NOT EXISTS qq_scheduled_taskbooks (
    origin_source TEXT NOT NULL,
    plan_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    schedule_kind TEXT NOT NULL,
    timezone TEXT NOT NULL,
    once_at REAL,
    local_time TEXT,
    weekday INTEGER,
    status TEXT NOT NULL,
    source_task_id TEXT,
    source_message_id TEXT,
    confirmed_task_id TEXT,
    confirmed_message_id TEXT,
    created_at REAL NOT NULL,
    confirmed_at REAL,
    execution_model TEXT NOT NULL DEFAULT 'ordinary_visible',
    model_choice_json TEXT,
    PRIMARY KEY(origin_source,plan_id, version)
);
CREATE TABLE IF NOT EXISTS qq_scheduled_runs (
    origin_source TEXT NOT NULL,
    run_id TEXT NOT NULL,
    plan_id TEXT NOT NULL,
    taskbook_version INTEGER NOT NULL,
    scheduled_for REAL NOT NULL,
    state TEXT NOT NULL,
    execution_task_id TEXT,
    outcome TEXT,
    error_json TEXT,
    final_message_id TEXT,
    created_at REAL NOT NULL,
    queued_at REAL,
    started_at REAL,
    completed_at REAL,
    UNIQUE(origin_source,plan_id, scheduled_for),
    PRIMARY KEY(origin_source,run_id)
);
CREATE INDEX IF NOT EXISTS qq_idx_scheduled_runs_state ON qq_scheduled_runs(origin_source,state, created_at, run_id);
