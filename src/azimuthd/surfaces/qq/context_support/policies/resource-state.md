# Controller turn resource state

For each Controller turn, the trusted task context includes one generated
`CONTROLLER-TURN-RESOURCE-STATE` block derived from the centrally maintained
compact snapshot. The block is informational and descriptive: stale,
malformed, missing or unreadable state becomes unknown and never triggers an
autonomous refresh. Warning and critical guidance may prefer lower-resource
paths or avoid browser-class high-memory activity, but it grants no cleanup,
restart, interruption, deployment, permission change or other operational
authority. Private bindings receive the approved detailed fields. Public
bindings receive only bounded component percentages, levels and snapshot age,
with guidance not to volunteer these operational values to public users.
