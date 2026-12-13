# Policy Packs

[简体中文](policy-packs.zh.md)

Packs are versioned distribution guidance, not preferences collected from a
user and not a grant to use tools or enter a protected workspace.

| ID | Guidance |
| --- | --- |
| `general` | New-install default: evidence, scope, useful results and readable delivery. |
| `developer` | Opt-in software and experimental guidance (the original four packs together). |
| `execution-closure` | Verify the actual delivered outcome and finish the authorized work. |
| `epistemic-probing` | Resolve checkable facts and ask about real user-owned decisions. |
| `constraint-hierarchy` | Separate invariants from adjustable implementation constraints. |
| `delivery-readability` | Match the format and thread to the actual recipient. |

```sh
azimuthctl packs list --json
azimuthctl packs render execution-closure
azimuthctl init --data-dir ./demo --policy-pack execution-closure --policy-pack delivery-readability
```

Routes accept an ordered list, `"default"`, `"all"`, or `"none"`. An empty
list also disables packs. Route selectors override platform defaults and then
the common defaults. If the selector is removed, the next binding refresh
removes it from the session. Existing explicit configuration and isolation
rules still apply; isolated prompt contexts suppress pack injection.
