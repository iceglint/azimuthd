from io import BytesIO
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import zipfile

import httpx
from PIL import Image
import pytest
from azimuthd.core.capabilities.media.rendering.service_assets.client import RenderServiceClient, RenderServiceError
from azimuthd.core.capabilities.media.rendering.service_assets.daily_report import DailyReportError, prepare_markdown

from azimuthd.core.capabilities.media.rendering.runtime import SOURCE as ROOT
DEPLOY = Path(__file__).parent
REAL_BROWSER = os.environ.get('RENDER_SERVICE_REAL_BROWSER_TEST') == '1'


def test_envelope():
    payload = {'title': '数学', 'markdown': '正文 $x$'}
    prepared = prepare_markdown(payload, {})
    assert prepared['markdown'] == payload['markdown']
    assert (prepared['width'], prepared['max_width'], prepared['page_height'], prepared['max_height']) == (1200, 2400, 2000, 2000)
    landscape = prepare_markdown({**payload, 'layout': 'landscape'}, {})
    assert (landscape['width'], landscape['page_height']) == (1600, 900)
    assert prepare_markdown({**payload, 'layout': 'portrait'}, {}) == prepared
    with pytest.raises(DailyReportError, match='invalid_markdown_layout'):
        prepare_markdown({**payload, 'layout': 'square'}, {})
    with pytest.raises(DailyReportError):
        prepare_markdown({**payload, 'html': '<p>x</p>'}, {})
    with pytest.raises(DailyReportError):
        prepare_markdown({**payload, 'markdown': '文' * 200000}, {})


@pytest.fixture(scope='module')
def live_service(tmp_path_factory):
    if not REAL_BROWSER:
        pytest.skip('set RENDER_SERVICE_REAL_BROWSER_TEST=1 for HTTP/browser tests')
    root = tmp_path_factory.mktemp('markdown-http')
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    log = (root / 'service.log').open('w+')
    process = subprocess.Popen([sys.executable, '-m', 'uvicorn', 'azimuthd.core.capabilities.media.rendering.service_assets.app:app', '--host', '127.0.0.1', '--port', str(port)], cwd=ROOT, env={**os.environ, 'PYTHONPATH': str(ROOT.parents[2]), 'RENDER_SERVICE_TEMP_ROOT': str(root / 'requests')}, stdout=log, stderr=log)
    url = f'http://127.0.0.1:{port}'
    try:
        # Allow the service's 45-second render deadline to finish; the 129+ page
        # regression must not be cut off by a shorter test-client deadline.
        with httpx.Client(base_url=url, timeout=60, trust_env=False) as client:
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                try:
                    if client.get('/health').status_code == 200:
                        break
                except httpx.TransportError:
                    pass
                if process.poll() is not None:
                    break
                time.sleep(.1)
            assert process.poll() is None
            assert client.get('/health').status_code == 200
            yield client, url, root
    finally:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
        log.close()


def post(client, markdown, *, layout='landscape'):
    payload = {'title': '验证', 'markdown': markdown}
    if layout is not None:
        payload['layout'] = layout
    return client.post('/v1/renderers/markdown/v1/render', files={'payload': ('payload.json', json.dumps(payload, ensure_ascii=False), 'application/json')})


@pytest.mark.parametrize('layout', [None, 'portrait', 'landscape'])
def test_platform_layout_actual_pages(live_service, layout):
    client, _, _ = live_service
    # The same real sample checks pagination and content preservation in both modes.
    result = manifest(post(client, (DEPLOY / 'examples/markdown-pages.md').read_text(), layout=layout))
    assert result['evidence']['text_preserved'] and result['evidence']['math_preserved']
    width, height = (1600, 900) if layout == 'landscape' else (1200, 2000)
    assert all(p['width'] == width and 128 <= p['height'] <= height for p in result['pages'])
    assert result['page_count'] > 1


def manifest(response):
    assert response.status_code == 200, response.text[:1000] if response.status_code != 200 else ''
    with zipfile.ZipFile(BytesIO(response.content)) as archive:
        result = json.loads(archive.read('manifest.json'))
        assert result['renderer'] == 'markdown'
        for page in result['pages']:
            with Image.open(BytesIO(archive.read(page['name']))) as image:
                image.load()
                assert image.size == (page['width'], page['height'])
        return result


@pytest.mark.parametrize('name,count', [('prose', 0), ('math', 10), ('pages', 19)])
def test_real_samples(live_service, name, count):
    client, _, root = live_service
    response = post(client, (DEPLOY / 'examples' / f'markdown-{name}.md').read_text())
    result = manifest(response)
    evidence = result['evidence']
    assert evidence['math_preserved'] and evidence['text_preserved'] and evidence['overflow_checked']
    assert evidence['math_count'] == count
    assert all(page['width'] == 1600 and 128 <= page['height'] <= 900 and page['width'] > page['height'] for page in result['pages'])
    if name == 'pages':
        assert result['page_count'] > 1
    (root / f'{name}.zip').write_bytes(response.content)


@pytest.mark.parametrize('prefix,line,index', [('# A\n\n$x$\n\n', 5, 2), ('| 列 |\n|---|\n| ', 3, 1), ('> 第一行\n> ', 2, 1), ('`$fake$`\n\n', 3, 1)])
def test_formula_identity_and_recovery(live_service, prefix, line, index):
    client, _, _ = live_service
    response = post(client, prefix + r'$\badcommand{x}$')
    assert response.status_code == 422
    error = response.json()
    assert error['error'] == 'formula_invalid' and not error['retryable']
    assert error['details']['formula'] == {'index': index, 'line': line, 'latex': r'\badcommand{x}'}
    assert manifest(post(client, prefix + r'$\sqrt{x}$'))['evidence']['math_preserved']


def test_wide_tall_and_corrected_retry(live_service):
    client, _, _ = live_service
    wide = '+'.join(f'x_{{{i}}}' for i in range(60))
    response = post(client, '前文 $a$\n\n$$' + wide + '$$')
    assert response.status_code == 422
    error = response.json()
    assert error['error'] == 'formula_too_wide'
    assert error['details']['formula'] == {'index': 2, 'line': 3, 'latex': wide}
    assert error['details']['measured_width'] > error['details']['available_width']
    tall = r'\begin{aligned}' + r'\\'.join('a&=b' for _ in range(90)) + r'\end{aligned}'
    response = post(client, '$$' + tall + '$$')
    assert response.status_code == 422 and response.json()['error'] == 'formula_too_tall'
    assert response.json()['details']['formula']['latex'] == tall
    medium_tall = r'\begin{aligned}' + r'\\'.join(f'a_{{{i}}}&=b_{{{i}}}+c_{{{i}}}' for i in range(28)) + r'\end{aligned}'
    grown = manifest(post(client, '前导说明段落。\n\n## 单块高公式\n\n$$' + medium_tall + '$$\n\n后续普通段落回到宽图高度。'))
    assert grown['page_count'] == 3
    assert grown['pages'][0]['width'] == 1600 and grown['pages'][0]['height'] <= 900
    assert grown['pages'][1]['width'] == 1600 and 900 < grown['pages'][1]['height'] <= 2000
    assert grown['pages'][2]['width'] == 1600 and grown['pages'][2]['height'] <= 900
    assert manifest(post(client, r'$$\begin{aligned}a&=b+c\\&=d\end{aligned}$$'))['evidence']['math_count'] == 1
    assert client.get('/health').status_code == 200


def test_code_dollars_and_table_head_repetition(live_service):
    client, _, _ = live_service
    md = '`$not_math$`\n\n```text\n$$not math$$\n```\n\n| $x$ | 值 |\n|---|---|\n'
    md += '\n'.join(f'| $a_{{{i}}}$ | {i} |' for i in range(65))
    result = manifest(post(client, md))
    assert result['page_count'] > 1 and result['evidence']['math_count'] == 66


def test_image_resource(live_service):
    client, _, _ = live_service
    image = BytesIO()
    Image.new('RGB', (80, 30), 'blue').save(image, format='PNG')
    response = client.post('/v1/renderers/markdown/v1/render', files={
        'payload': ('payload.json', json.dumps({'title': '图文', 'markdown': '$x$\n\n![图](resource:plot)'}), 'application/json'),
        'resource.plot': ('plot.png', image.getvalue(), 'image/png'),
    })
    assert manifest(response)['evidence']['math_count'] == 1
    assert post(client, '![图](https://example.com/a.png)').status_code == 422


@pytest.mark.asyncio
async def test_client_cli_errors(live_service, tmp_path):
    _, url, _ = live_service
    destination = tmp_path / 'output.zip'
    with pytest.raises(RenderServiceError) as info:
        await RenderServiceClient(url).render_markdown({'title': 'x', 'markdown': r'$\badcommand{x}$'}, destination)
    assert info.value.payload['details']['formula']['index'] == 1
    assert not destination.exists()
    source = tmp_path / 'input.md'
    source.write_text(r'$\badcommand{x}$')
    command = [sys.executable, str(DEPLOY / 'render_markdown.py'), str(source), str(destination), '--url', url]
    result = subprocess.run(command, capture_output=True, text=True, timeout=35)
    assert result.returncode == 2
    assert json.loads(result.stderr)['error'] == 'formula_invalid'
    source.write_text(r'$x^2$')
    result = subprocess.run(command, capture_output=True, text=True, timeout=35)
    assert result.returncode == 0, result.stderr
    assert destination.is_file()


def test_equation_number_and_trailing_prose(live_service):
    client, _, _ = live_service
    # Formula source text is counted by the renderer; trailing prose must not
    # disappear in Markdown parsing before the pagination coverage check.
    from azimuthd.core.capabilities.media.rendering.service_assets import app as service
    code = """
const {prepareMarkdown}=require('./markdown');
for(const markdown of ['$$x$$(7)', '$$x$$ trailing words']) {
 const result=prepareMarkdown({markdown,resources:[]});
 console.log(result.html);
}
"""
    parsed = subprocess.run([str(service.NODE), '-e', code], cwd=ROOT, capture_output=True, text=True, timeout=10)
    assert parsed.returncode == 0, parsed.stderr
    assert '(7)' in parsed.stdout and 'trailing words' in parsed.stdout
    assert manifest(post(client, '$$x$$(7)\n\n$$y$$ trailing words'))['evidence']['math_count'] == 2


def test_large_markdown_pipe_table_math_unicode_and_dynamic_width(live_service):
    client, _, _ = live_service
    # >16 KiB Markdown body must not be rejected by tool-trace's string_too_large cap.
    sections = [
        f'## 第 {i} 节\n\n推导说明文字与多步约束检查，确保超过 16 KiB 正文正常分页渲染：'
        f'$f_{{{i}}}(x) = \\sum_{{k=1}}^{{n}} \\alpha_k x^k$，状态记作 $S_{{\\mathrm{{边界}}}}$。\n'
        for i in range(120)
    ]
    table = (
        '| 维度 | 朴素 DP | 精确求解 | 复杂度 | 备注 |\n'
        '|---|---|---|---|---|\n'
        '| 查询量级 | 遍历 $|S_{\\text{reach}}|$，比实际多 $1\\sim 3$ 阶 | 仅展开 $|S_{\\text{critical}}|$ | '
        '节点界纯 $O(\\|\\mathcal{T}\\|\\log\\|\\mathcal{T}\\|)$ 算术 | 递推 $F(X)=\\max_a F(T(X,a))$ |\n'
    )
    wide_eq = (
        r'$$\ell_\theta(s_t, a \mid a_{<t}, \ell) = \ell_{\text{base}}(s_t, a) + '
        r'\Delta\ell_\phi\Bigl(\operatorname{CrossAttn}\bigl(z_{\text{plan}} + z_{\text{hist}},\, '
        r'Z_{\text{entity}}(s_t)\bigr),\; h_t,\; c_{i(a)},\; e_{j(a)},\; \psi_{\text{delta}}(s_t, a) \odot z_{\text{plan}},'
        r'\; \gamma_{\text{ctx}}(s_t, a_{<t}) \oplus z_{\text{goal}}\Bigr)$$'
    )
    markdown = '\n'.join(sections) + '\n' + table + '\n' + wide_eq
    assert len(markdown.encode('utf-8')) > 20 * 1024
    result = manifest(post(client, markdown))
    assert result['page_count'] >= 5
    assert result['evidence']['math_count'] == 120 * 2 + 5 + 1
    widths = {page['width'] for page in result['pages']}
    assert len(widths) == 1
    width = next(iter(widths))
    assert 1600 < width <= 2400
    assert all(page['height'] <= 900 for page in result['pages'])
    # Non-markdown metadata strings still enforce the 16 KiB string cap.
    oversized_title = client.post(
        '/v1/renderers/markdown/v1/render',
        files={
            'payload': (
                'payload.json',
                json.dumps({'title': '标题' * 9000, 'markdown': '$x$'}, ensure_ascii=False),
                'application/json',
            )
        },
    )
    assert oversized_title.status_code == 413
    assert oversized_title.json()['error'] == 'string_too_large'


def test_landscape_long_diff_crosses_128_pages(live_service):
    client, _, _ = live_service
    diff_lines = '\n'.join(f'+ line {i:04d}: landscape markdown diff verification' for i in range(2800))
    result = manifest(post(client, f'# 长代码变更\n\n```diff\n{diff_lines}\n```\n'))
    assert 128 < result['page_count'] <= 256
    assert all(page['width'] == 1600 and 128 <= page['height'] <= 900 for page in result['pages'])


def test_mermaid_diagrams_and_fallback(live_service):
    client, _, _ = live_service
    md = (
        '# 架构演进与公式 $x \\to y$\n\n'
        '```mermaid\n'
        'flowchart LR\n'
        '    A["Stage 0\\nRuntime Guard"] --> B["Stage 1\\nTask Compiler"]\n'
        '    B --> C["Stage 2\\nSession Engine"]\n'
        '```\n\n'
        '下面是语法错误的 Mermaid 块（应优雅回退为普通代码块，不报错中断）：\n\n'
        '```mermaid\n'
        'flowchart INVALID_DIRECTION\n'
        '    A ??? B\n'
        '```\n'
    )
    response = post(client, md)
    result = manifest(response)
    evidence = result['evidence']
    assert evidence['math_count'] == 1
    assert evidence['mermaid_count'] == 1
    boxes = evidence['mermaid_boxes']
    assert len(boxes) == 1
    box = boxes[0]
    assert box['page'] == 1 and box['name'] == 'page-001.png'
    assert box['width'] > 200 and box['height'] > 50
    with zipfile.ZipFile(BytesIO(response.content)) as archive:
        with Image.open(BytesIO(archive.read('page-001.png'))) as page_img:
            cropped = page_img.crop((box['x'], box['y'], box['x'] + box['width'], box['y'] + box['height']))
            assert cropped.size == (box['width'], box['height'])
