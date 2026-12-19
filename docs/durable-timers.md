# Durable timers

Arm during a task turn and then let that turn finish:

~~~sh
azimuthctl watch timer --delay 1h30m -m "Check operation status"
azimuthctl watch timer --at 2030-01-01T12:00:00Z --new-thread \
  --title "Recheck the operation" --brief-path notes.md -m "Read the startup document and verify the result."
~~~

--delay accepts seconds (including fractions) or a duration such as 30m,
24h, 2d, or 1h30m. --at accepts a future ISO-8601 timestamp with optional
offset. Timestamps without an offset are interpreted as UTC.

POST /v1/wakeups uses kind: "timer". Inside spec, set message and
exactly one of delay_seconds (numeric seconds or duration string)
and due_at (Unix seconds or ISO-8601). The default destination, "existing",
wakes the original session as before, including for bound periodic reminders.
A one-shot timer can instead set destination: "new_thread"; options are title,
brief_path, harness, model, and target: {"platform":"slack","channel":"CHANNEL_ID"}
(omit target to use the session's channel; do not supply a thread). A brief is
a pointer to a readable file inside both the source and destination workspaces.
Core captures the latest approved UTF-8 text at delivery preparation (up to
1 MiB; larger or invalid files fail instead of being truncated). New workers
read the captured version with azimuthctl watch brief; the path in the prompt
is a reference, not the reading interface. File changes made after preparation
do not affect that round. A semi-public Slack root shows the title only.
check_cmd is not supported.

Workspace-aware callers can set same_workspace: true in the timer spec.
This requires the source and destination workspace roots to match. Optionally
send workspace with the caller's canonical workspace root so that a command
launched out of a subdirectory fails early instead of opening an unusable
thread. Standalone Core timers do not require identical workspace roots if the
brief is accessible to both.

| Destination | New thread behavior |
| --- | --- |
| Slack with a non-public work binding | Opens a fresh Slack work thread; the worker gets a C2C startup prompt |
| QQ coordinator with a non-public binding | Creates a hidden QQ coordinator worker thread; no public C2C push |
| Ordinary QQ single conversation, CLI, other unsupported platforms, or public work binding | Rejected when arming; not downgraded to an original-session wakeup |

The task lease must authorize the C2C target, and source provenance is captured
at arm time. A lead handoff can move ownership of an armed timer without
changing its scheduled target. cancel_on_user_turn still disarms when a new
human input arrives before firing. A fired receipt records runtime_state.delivery_id:
this is Outbox admission, not proof the new thread has received the prompt.
Inspect the delivery separately if needed.

A receiving session's GET /v1/wakeups includes its host-bound
origin_wakeup receipt. The same session can read the brief through
GET /v1/wakeups/origin/brief; neither operation grants access to the
original session. To replace a still-armed timer without a race, use
replace: true with replace_wakeup_id set to the observed ID and reuse its
request_key. The old timer is left intact if validation fails.

An ordinary timer's request_key is scoped to its creator within the session.
Different speakers can use the same key independently. Retrying with the
same idempotency_token only reuses the caller's own timer. An authorized
Owner managing another creator's timer targets its wakeup_id explicitly:
use replace_wakeup_id to replace it, or pass the ID to watch cancel.
