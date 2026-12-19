"""Slack layout contract at the rasterizer boundary (no browser required)."""
from PIL import Image
import pytest

from azimuthd.core.edge.ports.contracts import Part
from formula_job import formula_job


@pytest.mark.asyncio
async def test_slack_display_and_2d_math_render_per_block_while_surrounding_paragraphs_stay_native(tmp_path, formula_job):
    """Turn the display formula and the 2-D paragraph into separate images in place."""
    from azimuthd.core.capabilities.media.rendering import MarkdownRenderer
    from azimuthd.surfaces.slack.product.presentation import Presentation as Slack

    renderer = MarkdownRenderer('http://renderer.invalid', tmp_path)
    slack = Slack(renderer=renderer)
    text = (
        '前置段落：在状态 $e$ 下通过 $\\rightarrow$ 转移。\n\n'
        '$$\\mathcal{L} = -\\log \\sigma(x)$$\n\n'
        '含二维分式的段落：似然比 $\\frac{\\pi_\\theta(y \\mid x)}{\\pi_{\\text{ref}}(y \\mid x)}$ 作为权重。\n\n'
        '末尾段落：超参 $\\beta = 0.1$ 保持原生 Markdown。'
    )
    parts = await slack.parts(Part('markdown', text=text))
    assert [p.kind for p in parts] == ['markdown', 'image', 'image', 'markdown']
    assert parts[0].text.strip() == '前置段落：在状态 `e` 下通过 → 转移。'
    for image in parts[1:3]:
        with Image.open(image.path) as decoded:
            assert decoded.format == 'PNG'
            decoded.verify()
    assert parts[3].text.strip() == '末尾段落：超参 `β = 0.1` 保持原生 Markdown。'
    display, paragraph = formula_job
    assert display['formulas'][0]['display'] is True
    assert paragraph['paragraphs'][0]['source'].strip().startswith('含二维分式的段落：')


@pytest.mark.asyncio
async def test_slack_math_renders_enclosed_unicode_labels_and_coalesces_adjacent_markdown(tmp_path, formula_job):
    """Keep mathematical labels and prose in sequence across each image boundary."""
    from pathlib import Path
    from azimuthd.core.capabilities.media.rendering import MarkdownRenderer
    from azimuthd.surfaces.slack.product.presentation import Presentation as Slack

    renderer = MarkdownRenderer('http://renderer.invalid', tmp_path)
    slack = Slack(renderer=renderer)
    text = (
        '## 一、信息价值分解\n\n'
        '先看两分量定义：\n\n'
        '$$\\underbrace{A+B}_{\\text{① 适应收益}} + \\underbrace{C+D}_{\\text{② 风险保费}}$$\n\n'
        '过渡说明第一段。\n\n'
        '过渡说明第二段。\n\n'
        '$$V_{\\beta} = \\frac{1}{\\beta}\\ln \\sum_k p_k e^{\\beta x_k}$$\n\n'
        '收尾结论。'
    )
    parts = await slack.parts(Part('markdown', text=text))
    assert [p.kind for p in parts] == ['markdown', 'image', 'markdown', 'image', 'markdown']
    assert '## 一、信息价值分解' in parts[0].text and '先看两分量定义：' in parts[0].text
    assert Path(parts[1].path).exists() and Path(parts[3].path).exists()
    assert '过渡说明第一段。' in parts[2].text and '过渡说明第二段。' in parts[2].text
    assert parts[4].text.strip() == '收尾结论。'
    request, = formula_job
    labeled, following = request['formulas']
    assert '① 适应收益' in labeled['latex'] and '② 风险保费' in labeled['latex']
    assert 'ln' in following['latex']


@pytest.mark.asyncio
async def test_slack_invalid_latex_falls_back_to_readable_block_without_blocking_valid_formulas_or_retrying_forever(tmp_path, monkeypatch, formula_job):
    """A bad formula degrades locally; only a transient renderer failure is retryable."""
    from pathlib import Path
    import httpx
    from azimuthd.core.edge.ports.contracts import CortexError, Session, Target
    import azimuthd.core.capabilities.media.rendering as core_rendering
    from azimuthd.core.capabilities.media.rendering import MarkdownRenderer
    import azimuthd.surfaces.slack.product.presentation as slack_pres
    from azimuthd.surfaces.slack.product.math.service import RenderError
    from azimuthd.surfaces.slack.product.presentation import Presentation as Slack

    renderer = MarkdownRenderer('http://renderer.invalid', tmp_path)
    session = Session('s', Target('slack', 'C1', '1.0'), str(tmp_path), {'artifact_dir': str(tmp_path)})
    slack = Slack(renderer=renderer)
    text = (
        '前置说明保持原生。\n\n'
        '$$\\left( x + \\bogusmacro{y}$$\n\n'
        '中间段落保持原生。\n\n'
        '$$V_{\\beta} = \\frac{1}{\\beta}$$\n\n'
        '末尾说明。'
    )
    parts = await slack.parts(Part('markdown', text=text), session=session)
    assert [p.kind for p in parts] == ['markdown', 'image', 'markdown']
    assert '前置说明保持原生。' in parts[0].text
    assert '```tex\n\\left( x + \\bogusmacro{y}\n```' in parts[0].text
    assert '中间段落保持原生。' in parts[0].text
    assert Path(parts[1].path).exists()
    assert parts[2].text.strip() == '末尾说明。'

    quote_invalid = '> $$\\frac{1}{2}\n\\bogus$$\n'
    recovered_quote = await slack.parts(Part('markdown', text=quote_invalid), session=session)
    assert recovered_quote == (Part('markdown', text='> `\\frac{1}{2} \\bogus`\n'),)

    async def structural_limit(sess, body, *, artifact_dir=None, prepared=None):
        raise RenderError('mixed_markdown_block_limit')

    full_document_attempts = []

    async def reject_400(url, md, title, *, layout='portrait'):
        full_document_attempts.append(md)
        raise CortexError('presentation_render_failed', "{'error': 'formula_invalid', 'http_status': 400}", category='presentation', retryable=True)

    async def transient_connect_error(url, md, title, *, layout='portrait'):
        raise httpx.ConnectError('renderer unreachable')

    monkeypatch.setattr(slack_pres, 'math_fallback', structural_limit)
    monkeypatch.setattr(core_rendering, 'render_markdown', reject_400)
    cross_block = '$$\\frac{1}{2}$$\n'
    degraded = await slack.parts(Part('markdown', text=cross_block), session=session)
    assert degraded == (Part('markdown', text=cross_block),)
    assert len(full_document_attempts) == 1

    monkeypatch.setattr(core_rendering, 'render_markdown', transient_connect_error)
    with pytest.raises(CortexError) as exc_info:
        await slack.parts(Part('markdown', text=cross_block), session=session)
    assert exc_info.value.retryable is True


@pytest.mark.asyncio
async def test_slack_list_items_and_1d_accents_do_not_drag_surrounding_prose_into_images(tmp_path, formula_job):
    """Rasterize the 2-D list item without consuming its text-only neighbors."""
    from pathlib import Path
    from PIL import Image
    from azimuthd.core.edge.ports.contracts import Session, Target
    from azimuthd.core.capabilities.media.rendering import MarkdownRenderer
    from azimuthd.surfaces.slack.product.presentation import Presentation as Slack

    renderer = MarkdownRenderer('http://renderer.invalid', tmp_path)
    session = Session('s', Target('slack', 'C1', '1.0'), str(tmp_path), {'artifact_dir': str(tmp_path)})
    slack = Slack(renderer=renderer)

    # Case 1: 1D accents (\hat, \vec, \bar, \underline), \implies, \Delta\text{HP}, and table \mid stay 100% native Markdown
    pure_1d_list_and_table = (
        '1. 留药概率 $\\hat{q}_{\\mathrm{keep}, j}(s) \\in [0, 1]$，单价 $\\vec{\\lambda}_{\\mathrm{pot}}$，'
        '均值策略 $\\bar{\\pi}(a_t \\mid O_t)$，下界 $\\underline{Q} \\ge 0$，长名称 $\\underline{candidate}$，最优归属 $z^*(\\ell) = \\arg\\min_z R_\\theta(O, a \\mid z)$，'
        '$\\Delta\\text{HP}$ $\\implies$ 省药。\n'
        '2. 规则表：\n\n'
        '| 项 | 表达式 |\n'
        '|---|---|\n'
        '| 分布 | $p_\\theta^{\\mathrm{rem}}(g \\mid s)$ |\n'
    )
    parts_1d = await slack.parts(Part('markdown', text=pure_1d_list_and_table), session=session)
    assert len(parts_1d) == 1 and parts_1d[0].kind == 'markdown'
    assert not formula_job
    assert '$' not in parts_1d[0].text
    assert '`q̂_{keep, j}(s) ∈ [0, 1]`' in parts_1d[0].text
    assert '`λ⃗_pot`' in parts_1d[0].text
    assert '`π̄(a_t | O_t)`' in parts_1d[0].text
    assert '`Q̲ ≥ 0`' in parts_1d[0].text
    assert '`' + ''.join(ch + '\u0332' for ch in 'candidate') + '`' in parts_1d[0].text
    assert '`z^*(ℓ) = argmin_z R_θ(O, a | z)`' in parts_1d[0].text
    assert '`ΔHP`' in parts_1d[0].text and '⟹' in parts_1d[0].text
    assert '| `p_θ^rem(g ∣ s)` |' in parts_1d[0].text

    # Case 2: Ordered list with an indented standalone display in item 3.
    list_with_indented_display = (
        '1. **输入**：\n'
        '   - 输入项按 Step $t$ 编号。\n'
        '2. **定义域**：\n'
        '   - 令 $h$ 非负。\n'
        '3. **分段函数**：\n'
        '   - 缺省曲线为 $u(h) = \\max(0, h) / H_{\\max}$。\n'
        '   - 只要把曲线 $u(h)$ 在存活区（$h \\ge 1$）补上存活跳变 $U_{\\mathrm{alive}}$：\n'
        '     $$u(0) = 0,\\qquad u(h) = \\frac{U_{\\mathrm{alive}} + h}{H_{\\max}} \\quad (h \\ge 1)$$\n'
        '     因此正半轴的斜率不变，截距仍为 $U_{\\mathrm{alive}}$。\n'
    )
    parts_list = await slack.parts(Part('markdown', text=list_with_indented_display), session=session)
    assert [p.kind for p in parts_list] == ['markdown', 'image', 'markdown']
    assert '1. **输入**' in parts_list[0].text
    assert 'Step `t`' in parts_list[0].text
    assert '\n2. **定义域**' in parts_list[0].text
    assert '\n3. **分段函数**' in parts_list[0].text
    assert '`u(h) = max(0, h) / H_max`' in parts_list[0].text
    assert Path(parts_list[1].path).exists()
    # Continuation prose after indented $$...$$ must be dedented (not a 4-space indented code block)
    assert parts_list[2].text.startswith('因此正半轴')
    assert '`U_alive`' in parts_list[2].text

    # Case 3: Multi-item list where ONLY item 2 has an inline 2D fraction — items 1 and 3 stay native Markdown
    list_with_single_2d_item = (
        '1. 第一条纯文字说明，带简单变量 $k = 1$，不应转图。\n'
        '2. 第二条含行内二维分式 $\\frac{\\pi_\\theta(a^+)}{\\pi_\\theta(a^+) + \\pi_\\theta(a^-)}$ 需要局部渲染。\n'
        '3. 第三条纯文字收尾，带状态 $s_t$，保持原生 Markdown。\n'
    )
    parts_partial = await slack.parts(Part('markdown', text=list_with_single_2d_item), session=session)
    assert [p.kind for p in parts_partial] == ['markdown', 'image', 'markdown']
    assert '1. 第一条纯文字说明' in parts_partial[0].text and '`k = 1`' in parts_partial[0].text
    assert '2. 第二条' not in parts_partial[0].text
    with Image.open(parts_partial[1].path) as img:
        img.verify()
    item, = formula_job[-1]['paragraphs']
    assert '第二条含行内二维分式' in item['source']
    assert '第一条纯文字说明' not in item['source'] and '第三条纯文字收尾' not in item['source']
    assert parts_partial[2].text.startswith('3. 第三条纯文字收尾') and '`s_t`' in parts_partial[2].text
