# Security

Report suspected vulnerabilities through [GitHub Private Vulnerability Reporting](https://github.com/iceglint/azimuthd/security/advisories/new).
If the private form is unavailable, request a private contact route from the
maintainers. A public issue may ask how to contact the maintainers privately,
but must not identify the vulnerability, affected endpoint, or attach evidence.
Wait for a maintainer to provide a non-public destination before sending details.
In the private report include the affected version, scope and impact; redact
tokens, account IDs and unrelated private data. Do not test against systems you
do not own or operate.

- Bind Task API and OneBot endpoints to trusted interfaces. Use HTTPS for
  authenticated remote traffic. Authenticate and authorize service identities
  and task leases separately.
- Keep public routes and private workspaces, backend state, credentials and tools
  separate. Unknown and unauthorized private objects should be indistinguishable
  to public callers. A route label, help card or prompt cannot grant authority.
- Treat an owner terminal and profile hosting the DSH management plugin as trusted.
  Keep their local executables and configuration under the service owner's control.
- Store credentials outside source and export trees with service-owner
  permissions. Do not use a published demo as a public API deployment template.
