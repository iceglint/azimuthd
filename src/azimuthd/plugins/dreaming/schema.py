from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator
import yaml

JobId = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]+$")]
TEMPLATES = {
    "preference": (
        "buffer",
        "Review new pending evidence against current scoped preferences. Merge equivalent requirements "
        "into short hot cards; keep reasons, scope and evidence in cold records. Distinguish explicit "
        "requirements from incidental observations. Report changed cards and unresolved candidates.",
    ),
    "project": (
        "git",
        "Inspect changed files and nearby references against current project decisions. Use mtime as "
        "evidence, not a deletion rule. Check for active work before archiving obsolete material. "
        "Report what changed, what remains in use and any unresolved ownership decisions.",
    ),
    "group_memory": (
        "group_history",
        "Use new messages from this group to update its member and topic cards. Separate attributed "
        "facts, one-time events and inferences; correct superseded material without merging unrelated "
        "people or groups. Report changed cards with their supporting source references.",
    ),
}


PRESETS = {
    "session-digest": (
        "session",
        "Summarize decisions, pitfalls and open tasks since the cursor in completed private sessions.",
        "Use the selected session IDs and turn references to read only their incremental evidence "
        "(for example with trace-view). Update a concise periodic note such as docs/session-digest.md.",
    ),
    "workspace-tidy": (
        "git",
        "Check changed documents, stale drafts and duplicate scripts in a Git workspace.",
        "Check local links and identify obsolete drafts or duplicate "
        "tools. Use mtime as a clue, not a deletion rule. Propose archival after checking active references; "
        "do not delete active files.",
    ),
    "preference-grooming": (
        "session",
        "Review recurring communication and work habits from completed private sessions.",
        "Read the incremental session or pending buffer evidence. Propose merging repeated preferences "
        "into concise hot cards with source and rationale in cold records. Preview a diff and preserve "
        "rollback before any authorized write. Never change safety constraints or other users' profiles.",
    ),
    "group-memory": (
        "group_history",
        "Update member and topic notes from a configured group JSONL or SQLite history.",
        "Use only this group's new messages. Keep facts, one-time events and inferences separate, correct "
        "expired information, and cite the underlying messages. Do not merge people across groups.",
    ),
    "tool-reuse-harvest": (
        "session",
        "Optional: review repeated scratch scripts and improve reusable workspace tools.",
        "Review incremental source evidence and inspect bin/. Prefer existing tools; only extract stable, "
        "parameterizable operations into executable workspace tools with usage notes and a minimal check. "
        "Respect the current announce_tool_reuse policy; keep internal paths out of silent replies.",
    ),
}
TEMPLATES.update({key: (probe, f"{summary} {instruction}")
                  for key, (probe, summary, instruction) in PRESETS.items()})
TEMPLATES['history-import'] = ('history_import', 'Import external conversation IO into the local history database.')
STARTER = tuple(key for key in PRESETS if key != "tool-reuse-harvest")


def preset_catalog():
    return {
        "starter": list(STARTER),
        "presets": [{"id": key, "probe": probe, "summary": summary, "in_starter": key in STARTER}
                    for key, (probe, summary, _) in PRESETS.items()],
    }


def preset_config(name, *, core_db, workspace, group_history):
    keys = STARTER if name == "starter" else (name,)
    paths = {"session": core_db, "git": workspace, "group_history": group_history}
    return DreamConfig.model_validate({"jobs": [
        {"id": key, "template": key, "path": paths[PRESETS[key][0]]} for key in keys
    ]}).model_dump(mode="json", exclude_none=True)


class DreamJobSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: JobId
    template: str
    path: Path
    probe: Literal["buffer", "git", "session", "group_history", "history_import"] | None = None
    table: Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")] | None = None
    session_id: str | None = None
    core_db: Path | None = None
    target: dict[str, str] | None = None
    api_url: str | None = None
    instruction: str | None = None
    cooldown_seconds: int = Field(default=0, ge=0)
    max_runs_per_day: int | None = Field(default=None, ge=0)
    history_source: Literal['all','codex','claude','agy','dsh','opencode'] = 'all'

    @property
    def probe_kind(self):
        return self.probe or TEMPLATES[self.template][0]

    @property
    def prompt(self):
        return self.instruction or TEMPLATES[self.template][1]

    @model_validator(mode="after")
    def coherence(self):
        if self.template not in TEMPLATES:
            raise ValueError("unknown Dreaming template")
        if self.session_id and not self.core_db and self.probe_kind != "session":
            raise ValueError("session activity checks require core_db")
        if self.target is not None:
            if not all(
                self.target.get(key) for key in ("platform", "channel")
            ) or self.target.keys() - {"platform", "channel", "thread"}:
                raise ValueError(
                    "target requires platform and channel, with optional thread"
                )
        if self.api_url and (not self.target or not self.core_db):
            raise ValueError("API runner requires target and core_db for settlement")
        if self.probe_kind == 'history_import' and (self.api_url or self.target):
            raise ValueError('history import runs locally without a target')
        return self


class DreamConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    jobs: list[DreamJobSpec]
    event_db: Path | None = None

    @model_validator(mode="after")
    def unique(self):
        if len({j.id for j in self.jobs}) != len(self.jobs):
            raise ValueError("duplicate job ID")
        return self

    @classmethod
    def load(cls, path):
        path = Path(path)
        config = cls.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
        for job in config.jobs:
            job.path = path.parent / job.path
            if job.core_db:
                job.core_db = path.parent / job.core_db
        if config.event_db:
            config.event_db = path.parent / config.event_db
        return config
