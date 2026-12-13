# Independent review

Run `azimuth-independent-review dispatch --title TITLE --draft TEXT --dry-run`
to inspect the exact payload before sending. Send only with authorization for
the selected reviewer and excerpts. Use `--stage`, `--attach-slice FILE:START-END`
and `--invariants` as needed. The real send needs a
current Task API lease and the configured review destination.

Use `status` for the local slot and admission receipt. Do not redispatch to
obtain delivery confirmation. The reviewer uses the supplied `reply-back`
command once. PASS and NO_DOMINATING_ALTERNATIVE are display-only; other
valid verdicts wake the original task. Do not start a second round after REVISE.
The lease is supplied in the environment, never in a prompt, file or dry run.
