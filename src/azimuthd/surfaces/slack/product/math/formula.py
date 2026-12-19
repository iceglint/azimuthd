"""Formula-only PNGs from the existing local KaTeX/Chromium environment."""
from azimuthd.tools.process.environment import env_value
from azimuthd.core.edge.ports.paths import setting as deployment_setting
from azimuthd.core.edge.ports import paths
from azimuthd.core.capabilities.media.rendering import runtime as render_runtime
import asyncio
import json
import logging
import os
from pathlib import Path
import tempfile


from azimuthd.tools.process.process import stop_process
from azimuthd.surfaces.slack.product.math.service import RenderError

DEFAULT_SERVICE_ROOT = deployment_setting('CORTEX_RENDER_SERVICE_ROOT', str(render_runtime.SOURCE))
DEFAULT_RUNTIME = deployment_setting('CORTEX_PLAYWRIGHT_RUNTIME', str(paths.resolve_state_dir() / 'playwright'))
RENDER_SLOTS = asyncio.Semaphore(2)
LOG = logging.getLogger(__name__)
RENDER_STAGES = {'setup', 'launch', 'page', 'layout', 'capture', 'close'}


async def render_job(config, script, request, validate, *, max_pixels=2400 * 1600,
                     group_by_index=False):
    """Run a bounded local renderer with the same isolation and PNG checks."""
    try:
        return await _run_job(config, script, request, validate, max_pixels, group_by_index)
    except TimeoutError as exc:
        raise RenderError('render_timeout') from exc
    except OSError as exc:
        raise RenderError('formula_renderer_io') from exc


async def _run_job(config, script, request, validate, max_pixels, group_by_index):
    runtime = config.get("formula_runtime", {})
    info = render_runtime.inspect(render_runtime.runtime_dir(config))
    service = runtime.get("service_root", DEFAULT_SERVICE_ROOT)
    legacy = service != str(render_runtime.SOURCE)
    binaries = {
        "node": runtime.get("node", (None if legacy else info["node"]) or DEFAULT_RUNTIME + "/node"),
        "chromium": runtime.get("chromium", (None if legacy else info["chromium"]) or DEFAULT_RUNTIME + "/chromium"),
        "playwright_entrypoint": runtime.get("playwright_entrypoint", DEFAULT_RUNTIME + "/playwright-mcp.js" if legacy else None),
        "service_root": service,
    }
    if any(not Path(path).is_absolute() or not Path(path).exists()
           for path in binaries.values() if path is not None):
        raise RenderError("formula_runtime_unavailable")
    env = {"PATH": os.defpath, "LANG": "C.UTF-8", "NODE_PATH": info["node_modules"]}
    for key in ("SANS_FONT", "CJK_FONT", "MONO_FONT"):
        name = "RENDER_SERVICE_" + key
        if value := deployment_setting(name):
            env[name] = value
    if info["emoji_font"]:
        env["RENDER_SERVICE_EMOJI_FONT"] = info["emoji_font"]
    async with RENDER_SLOTS:
        with tempfile.TemporaryDirectory(prefix='slack-formulas-') as temporary:
            root = Path(temporary)
            request = {**request, **{k: v for k, v in binaries.items() if k != 'node'},
                       'font_source': str(render_runtime.SOURCE), 'output_dir': temporary, 'max_pixels': max_pixels}
            input_path = root / 'input.json'
            input_path.write_text(json.dumps(request, ensure_ascii=False))
            process = await asyncio.create_subprocess_exec(
                binaries['node'], str(Path(__file__).with_name(script)), str(input_path),
                cwd=temporary, env={**env, 'HOME': temporary},
                start_new_session=True, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
            try:
                timeout = float(runtime.get('timeout_seconds', env_value('AZIMUTH_RENDER_TIMEOUT', 30)))
                output, _ = await asyncio.wait_for(process.communicate(), timeout)
            except BaseException:
                await stop_process(process)
                raise
            if len(output) > 256 * 1024:
                raise RenderError('invalid_formula_manifest')
            try:
                result = json.loads(output)
            except ValueError:
                raise RenderError('invalid_formula_manifest') from None
            if not isinstance(result, dict):
                raise RenderError('invalid_formula_manifest')
            if code := result.get('error'):
                if not isinstance(code, str):
                    raise RenderError('invalid_formula_manifest')
                stage = result.get('stage')
                if isinstance(stage, str) and stage in RENDER_STAGES:
                    # Never log the raw Playwright error; it can contain input.
                    LOG.warning("Slack math %s failed during %s", script, stage)
                raise RenderError(code)
            images = result.get('images', [])
            if process.returncode or result.get('overflow_checked') is not True:
                raise RenderError('unverified_render')
            try:
                validate(result)
            except (AttributeError, KeyError, TypeError, ValueError):
                raise RenderError('invalid_formula_manifest') from None
            pages = []
            for entry in images:
                raw = (root / entry['name']).read_bytes()
                if len(raw) > 8 * 1024 * 1024:
                    raise RenderError('formula_image_too_large')
                from PIL import Image
                with Image.open(root / entry['name']) as picture:
                    width, height = picture.size
                    # Chromium rounds fractional element bounds at the screenshot boundary.
                    if (picture.format != 'PNG' or width < 1 or height < 1 or width * height > max_pixels
                            or abs(width - entry['width']) > 2 or abs(height - entry['height']) > 2):
                        raise RenderError('invalid_formula_png')
                    try:
                        picture.verify()
                    except SyntaxError:
                        raise RenderError('invalid_formula_png') from None
                pages.append((raw, width, height))
            if group_by_index:
                groups = [[] for _ in request['paragraphs']]
                for entry, page in zip(images, pages):
                    groups[entry['index']].append(page)
                # Keep the established single-PNG result for ordinary assets.
                return [group[0] if len(group) == 1 else group for group in groups]
            return pages


async def render_formulas(config, formulas):
    if not 1 <= len(formulas) <= 20:
        raise RenderError('formula_limit')

    def validate(result):
        images = result.get('images', [])
        if (result.get('renderer') != 'formula' or result.get('version') != 2
                or result.get('math_preserved') is not True or len(images) != len(formulas)):
            raise RenderError('unverified_formula')
        for index, entry in enumerate(images):
            if (entry.get('index') != index or entry.get('name') != f'formula-{index + 1}.png'):
                raise RenderError('unverified_formula')

    return await render_job(config, 'formula_renderer.js',
        {'formulas': [{'latex': f.latex, 'display': f.display} for f in formulas]}, validate,
        max_pixels=2400 * 1600)
