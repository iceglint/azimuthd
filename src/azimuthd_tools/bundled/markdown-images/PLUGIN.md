# Markdown images

- `md-render health`: check the service.
- `md-render render report.md --layout landscape -o ./rendered`: write ordered
  PNGs and a JSON manifest. Use `--text` or `--stdin` for inline input, and
  `--resource NAME=FILE` with `![caption](resource:NAME)` for local images.
- `md-render send report.md --request-key-prefix report-42`: with an active
  task lease, send pages in order to the current conversation and confirm
  each delivery. Retry an incomplete run with the same prefix and inputs;
  inspect the receipt before retrying a failed delivery.

Local CLI: `--service-url`, `CORTEX_RENDER_URL`, configured `renderer_url`,
then the local render runtime. Use `azimuthctl render setup` and
`azimuthctl serve` to enable local rich rendering. The local command also
has an `azimuth-md-render` alias.

In the portable registry, `health` and `render` are public; `send` is scoped
and needs an explicit grant (the built-in `local` identity is granted).
A controller deny wins over a grant. Public/managed calls use an
administrator-provisioned Markdown image route; the card does not create
that route or grant task delivery rights.
