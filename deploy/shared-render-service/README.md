# Shared render service

Local FastAPI service for named, versioned, server-owned HTML/CSS renderers. It keeps one Node/Chromium worker resident and creates a fresh BrowserContext and Page for each serial request.

## Contract

- `GET /health`: `200` only when the worker and browser are ready.
- `GET /v1/renderers`: renderer catalog.
- `POST /v1/renderers/tool-trace/v1/render`: legacy fixed `1320 x 2040` pages.
- `POST /v1/renderers/tool-trace/v2/render`: landscape pages with a `1280`
  pixel width and content-fitted height.
- `POST /v1/renderers/daily-report/v1/render`: server-owned daily-report layout with `1200`-pixel-wide, content-height pages.
- `POST /v1/renderers/markdown/v1/render`: Markdown with inline/block KaTeX, offline Mermaid, portrait or landscape pages, and Mermaid crop coordinates in the manifest.

The multipart request contains one `payload` file part with media type `application/json`. Its body is `{"items":[...]}`. Each item envelope contains exactly `index`, `item`, and `preview_ref`. Preview parts use `preview.<ref>`. The service rejects unknown fields, raw Codex items, arbitrary HTML, URLs, caller filesystem paths, missing/extra previews, invalid images, and requests outside documented bounds.

Success is an `application/zip` body containing `manifest.json` and
`page-001.png` onward. Version one retains the fixed top-level `page_width` and
`page_height` fields. Version two declares `width` and `height` on every page.
It keeps the `1280 x 720` layout as the pagination canvas, then crops each page
that fits to its rendered content plus the existing 34-pixel bottom padding.
An ordinary or final partial page may therefore be shorter than 720 pixels.
A v2 page remains bounded to 128-2040 pixels of height at the service and
Controller archive boundary.
A single entry that cannot fit the base canvas may still grow its page up to
`1280 x 2040`. Existing legal v2 heights remain accepted. Page breaks depend
only on rendered height; there is no per-page item-count limit. One tool-trace
request may contain up to 512 adapted items and return up to 128 ordered pages;
the JSON payload remains bounded to 2 MiB and the archive remains bounded to
32 MiB. These are resource ceilings, not page-splitting instructions for the
caller. Errors use the
stable `service`, `renderer`, `version`, `error`, and `retryable` envelope. The
service does not send QQ messages or store task/history records.

The daily-report renderer uses the same multipart envelope. Its payload contains `title`, a complete `markdown` string, optional ordered `metadata`, and optional structured `bar_charts`. Markdown selects chart placement with `![label](chart:chart-id)`. Existing image resources use `![caption](resource:ref)` plus a matching `resource.<ref>` file part. Arbitrary HTML, external URLs, caller paths, unused resources, duplicate references, and unknown fields are rejected. Bar series colors, typography, scale presentation, pagination, and PNG sizing remain service-owned. Numeric zero is distinct from a missing value; every missing value must include `missing_reason`.

Daily-report pages are `1200` pixels wide and between `128` and `2000` pixels high. Their actual height comes from the rendered header, content, footer, and normal page padding rather than a fixed short-page floor. Paragraphs, code blocks, and tables paginate by rendered geometry; chart rows and resource images stay atomic. The manifest includes per-page dimensions and browser-side evidence for text coverage and overflow checks. The renderer never recalculates totals or fills absent business data.

## Local run

The canonical Python and browser sources live in `src/azimuthd/core/rendering/service_assets/` and are installed with the wheel. This deployment directory contains examples, tests, and an optional process template.

    pip install 'azimuthd[rendering]'
    azimuthctl render setup
    azimuthctl render status --json
    azimuthctl render serve --port 18187

See the [standalone guide](../standalone/README.md#rich-rendering) for runtime
discovery, dependencies, overrides, and Docker. Run as a non-privileged account.
The service's
`RENDER_SERVICE_TEMP_ROOT` must be a real directory owned by that account with
no group or other permissions; startup refuses a symlink or shared directory.

The service is serial. Busy requests receive `429`; render deadlines receive `504`; browser/worker unavailability receives `503`. There is no automatic one-shot-browser fallback.

## Local tests

From the project root run `pytest deploy/shared-render-service`. To include real
Chromium tests, set `RENDER_SERVICE_REAL_BROWSER_TEST=1` and provide the setup
runtime's `node_modules` in `NODE_PATH`; set `RENDER_SERVICE_NODE`,
`RENDER_SERVICE_CHROMIUM`, `RENDER_SERVICE_EMOJI_FONT`, and
`CORTEX_RENDER_RUNTIME_DIR` to the installed runtime paths. This exercises the
HTTP layouts, browser recovery, and the Slack paragraph renderer.

To reproduce a daily-report request against a locally started candidate service:

    python render_daily_report.py examples/daily-report-usage.json /tmp/daily-report.zip

Add each referenced image as `--resource ref=/absolute/path/image.png`. Extract the returned archive to inspect `manifest.json` and the ordered PNG pages. Short, long, and native-bar examples live under `examples/`.

## Compatibility and rollout order

Version one remains available for already deployed clients. A later deployment should install and verify this service first, then update Controllers to clients that request version two. Removing version one is outside this release. Copying this directory into a release or starting the example service is a separate deployment action; this repository source does not activate anything by itself.

The larger ordered-page contract does not add a renderer version, but older
Controller clients reject archives containing more than 20 pages. For this
capacity change, deploy the updated Controller archive parser before the
updated service. Short v1/v2 responses remain compatible throughout; long
responses become available only after both sides are updated.
