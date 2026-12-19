# Slack channel member roles
The native Slack adapter keeps the existing route, reply mode, workspace, and
native conversation. The actor role applies to the human who sent the admitted event.
It is not inferred from Slack channel visibility, quotes, or message text.

- `slackctl public-access` shows member-admission configuration. The existing
  `public_channel_members_enabled` setting keeps its public-only meaning.
  `slackctl public-access --enable --include-private` enables the new
  `channel_members_enabled` setting for joined public and private channels.
  `--disable` disables both switches. No Slack invitation or route write is made.
- A non-owner in a Slack channel must pass current conversation type and
  membership checks. The metadata must show the bot is a member, or the
  paginated membership list must contain it. A Slack API error is retried by
  the durable listener instead of being accepted as a membership decision.
  Direct messages are not opened to collaborators. Only admitted interaction
  records are stored in Core and its normal trace projection.
- The Core input, native steer, visible history, and reconstructed historical
  input distinguish roles. Cross-session continuity is not generated on
  collaborator turns. Core queues different human speakers behind the current
  speaker instead of letting them steer or batch into that speaker's turn.
- Cortex stamps `c2c_provenance` at enqueue from the sending turn and durable
  Inbox history, not from request or message claims. The target receives
  `owner`, `collaborator`, `service`, or `unverified` separately from the
  human-only `actor_role`. Legacy edges can be resolved from recorded upstream
  deliveries within a bounded lookback. Shared source configurations
  (`public`/`semi_public`) and collaborator taint cannot relay as Owner;
  collaborator C2C cannot inherit cross-session continuity or enter an Owner
  batch or steer. An independent direct Owner turn is still evaluated on its
  own inputs.
- An `owner` C2C permits verifying the referenced Owner approval and acting
  within that approved scope, not treating the C2C itself as a new approval.
  Other provenance values do not confer this permission. Integration
  escalation retains its service identity and can carry Owner provenance
  only when all submitting origins qualify.
- Owner alone can override the top-level model/harness or invoke privileged
  IM administration. A collaborator can stop their own work in their own
  thread. If the real thread root was not admitted, the adapter verifies its
  exact timestamp against Slack history and retains only the author, not the
  unadmitted message. The stop targets the checked turn ID. A collaborator's
  force-stop neither cancels other users' queued items nor
  cancels session wakeups or pauses an Owner Goal.
- `!m`/`!m list` are reads. Session Goal, OAuth, update setting/install, fork,
  and nomination preserve the Owner boundary. The calibration command's
  self-managed draft/user card cannot write an Owner card for another actor.
  Dreaming preference evidence checks the configured Owner actor. General
  reaction facts remain events, not elevation; owner-only consumers verify
  their actor separately.
- `reply_mode` remains the value read by the active routing schema. In v3 the
  former legacy worker `!reply-mode` file writer is not in the native command
  dispatch; this change does not add a shared v3 route writer or change any
  existing channel reply settings.

Role guidance and suppression of automatic recall are not tool or filesystem
sandboxing. A native conversation can retain already-seen material; previous
Slack messages remain visible according to Slack membership. Do not treat a
shared thread as a hard security boundary for host tools or private data.

See Slack [conversation metadata](https://docs.slack.dev/reference/methods/conversations.info/)
and [paginated membership](https://docs.slack.dev/reference/methods/conversations.members/).
