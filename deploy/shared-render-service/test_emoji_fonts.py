"""Headless Chromium font selection and app-level PNG checks."""
from io import BytesIO
import json
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace
from zipfile import ZipFile

from PIL import Image
import pytest

from azimuthd.core.capabilities.media.rendering.service_assets import app as service
from azimuthd.surfaces.slack.product.math.paragraph import render_paragraphs
from test_markdown import ROOT, REAL_BROWSER, live_service, post

SAMPLES = ["😀", "😂", "😎", "⚡", "⚠", "⚠️", "✅", "❌", "✔️", "❤️", "✨", "⭐",
           "🎉", "🔥", "👍🏽", "👨‍💻", "🏳️‍🌈", "🇨🇳", "1️⃣", "2️⃣", "3️⃣", "#️⃣", "*️⃣"]
PLAIN = ["0123456789 # *", "，。", "→"]
MIXED = "经典 😀 😂 ⚡ ⚠️ 1️⃣；普通数字 0123456789 # *，数学箭头 → 和公式 $\\frac{x}{2}$。"
pytestmark = pytest.mark.skipif(not REAL_BROWSER, reason="requires real Chromium and COLRv1")


def evidence_dir():
    if value := os.environ.get("RENDER_TEST_EVIDENCE_DIR"):
        directory = Path(value)
        directory.mkdir(parents=True, exist_ok=True)
        return directory


def test_chromium_uses_custom_font_for_emoji_but_not_plain_text():
    script = r"""
const { chromium } = require('playwright-core');
const { fontStyles, sansFamily, monoFamily, markEmojiSequences } = require('./fonts.js');
async function main() {
  const values = JSON.parse(process.argv[1]);
  const browser = await chromium.launch({executablePath:process.env.RENDER_SERVICE_CHROMIUM, args:['--no-sandbox']});
  try {
    const page = await browser.newPage();
    await page.setContent('<style>' + fontStyles() + 'body {font:25px ' + sansFamily +
      '} code {font-family:' + monoFamily + '}</style><div id="samples"></div>');
    await page.evaluate(values => {
      for (const [i, value] of values.entries()) {
        for (const tag of ['span', 'code']) {
          const el = document.createElement(tag);
          el.id = tag + i;
          el.textContent = value;
          document.querySelector('#samples').append(el, ' ');
        }
      }
    }, values);
    await page.evaluate(markEmojiSequences, '#samples');
    await page.evaluate(() => document.fonts.ready);
    const cdp = await page.context().newCDPSession(page);
    await cdp.send('DOM.enable');
    await cdp.send('CSS.enable');
    const {root} = await cdp.send('DOM.getDocument');
    const results = [];
    for (const [i, value] of values.entries()) {
      for (const tag of ['span', 'code']) {
        const selector = '#' + tag + i;
        if (await page.locator(selector).textContent() !== value) throw Error('Changed text: ' + value);
        const {nodeId} = await cdp.send('DOM.querySelector', {nodeId:root.nodeId, selector});
        const {fonts} = await cdp.send('CSS.getPlatformFontsForNode', {nodeId});
        results.push({tag, value, fonts});
      }
    }
    console.log(JSON.stringify(results));
  } finally { await browser.close(); }
}
main().catch(err => {console.error(err); process.exitCode=1;});
"""
    result = subprocess.run([str(service.NODE), "-e", script, json.dumps(SAMPLES + PLAIN)],
                            cwd=ROOT, capture_output=True, text=True, timeout=25)
    assert result.returncode == 0, result.stderr
    evidence = json.loads(result.stdout)
    if target := evidence_dir():
        (target / "chromium-fonts.json").write_text(json.dumps(evidence, ensure_ascii=False, indent=2))
    for row in evidence:
        fonts = row["fonts"]
        if row["value"] in SAMPLES:
            assert len(fonts) == 1 and fonts[0]["isCustomFont"] and fonts[0]["glyphCount"] == 1, row
            assert fonts[0]["familyName"] == "Noto Color Emoji", row
        else:
            assert fonts and not any("emoji" in f["familyName"].lower() for f in fonts), row


def has_emoji_colors(png):
    # The Slack paragraph has no colored styles besides Emoji; ignore
    # near-neutral text and pixel antialiasing at its edges.
    with Image.open(BytesIO(png)) as image:
        pixels = image.convert("RGB").get_flattened_data()
        return sum(max(p) - min(p) > 120 for p in pixels) > 100


@pytest.mark.asyncio
async def test_slack_paragraph_uses_runtime_and_preserves_mixed_text():
    images = await render_paragraphs({}, [SimpleNamespace(markdown=MIXED, parsed=None)])
    png, _, _ = images[0]
    assert has_emoji_colors(png)
    if target := evidence_dir():
        (target / "slack-paragraph.png").write_bytes(png)


@pytest.mark.parametrize("layout", ["portrait", "landscape"])
def test_real_markdown_with_emoji_uses_complete_pages(live_service, layout):
    source = "\n\n".join(("# Emoji", " ".join(SAMPLES), MIXED,
                            "| 状态 | 表情 |\n| --- | --- |\n| ⚠ | `1️⃣ 123` |",
                            '```mermaid\nflowchart LR\nA["😀 输入"] --> B["⚡ 输出"]\n```'))
    source_file = os.environ.get("RENDER_TEST_BASELINE_MARKDOWN")
    if source_file:
        source = Path(source_file).read_text()
    response = post(live_service[0], source, layout=layout)
    assert response.status_code == 200, response.text[:2048]
    with ZipFile(BytesIO(response.content)) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        assert manifest["evidence"]["text_preserved"] and manifest["evidence"]["overflow_checked"]
        assert len(manifest["evidence"]["mermaid_boxes"]) == 1
        if target := evidence_dir():
            folder = target / layout
            folder.mkdir(exist_ok=True)
            for name in archive.namelist():
                (folder / name).write_bytes(archive.read(name))


def test_mermaid_native_svg_targets_colrv1_without_clipping(tmp_path):
    script = r"""
const {chromium} = require('playwright-core');
const {prepareMarkdown} = require("./markdown.js");
const {renderDailyReport} = require("./daily_report.js");
const input = {resources: [], charts: [], metadata: [], title: "Native SVG",
  width: 1200, max_width: 2400, page_height: 900, min_height: 128, max_height: 2000,
  markdown: ['```mermaid', '---', 'config:', '  htmlLabels: false', '  flowchart:',
  '    htmlLabels: false', '---', 'flowchart LR', 'A["⚠"] --> B["😀"] --> C["1️⃣"] --> D["0123456789"]',
  '```'].join('\n')};
(async () => {
  Object.assign(input, prepareMarkdown(input));
  const browser = await chromium.launch({executablePath:process.env.RENDER_SERVICE_CHROMIUM, args:['--no-sandbox']});
  try {
    const create = browser.newContext.bind(browser);
    let evidence;
    browser.newContext = async (...args) => {
      const context = await create(...args);
      const close = context.close.bind(context);
      context.close = async () => {
        try { evidence = await probe(context.pages()[0]); } finally { await close(); }
      };
      return context;
    };
    async function probe(page) {
    const labels = await page.locator('svg .node text').evaluateAll(nodes => nodes.map((el, i) => {
      el.id = 'font-evidence-' + i;
      const b = el.getBoundingClientRect();
      const rect = el.closest('.node').querySelector('rect').getBoundingClientRect();
      const svg = el.ownerSVGElement.getBoundingClientRect();
      const contained = box => b.left >= box.left - 1 && b.right <= box.right + 1
        && b.top >= box.top - 1 && b.bottom <= box.bottom + 1;
      return {id: el.id, value: el.textContent.trim(), fits:contained(rect) && contained(svg),
        sequence:!!el.querySelector('tspan.azimuth-emoji-sequence')};
    }));
    for (const label of labels) {
      const el = page.locator("#" + label.id);
      const base = label.sequence ? el.locator("tspan.azimuth-emoji-sequence") : el;
      const node = el.locator("xpath=ancestor::*[contains(concat(' ', normalize-space(@class), ' '), ' node ')][1]");
      const capture = () => node.screenshot({animations: "disabled"});
      const original = await capture();
      const previous = await base.getAttribute("style");
      const vector = label.sequence ? "Azimuth Emoji Sequence" : "Azimuth Emoji";
      const exact = label.value === "0123456789" ? "Arial" : vector;
      const other = label.value === "0123456789" ? "Azimuth Emoji Sequence" : "DejaVu Sans";
      for (const [name, family] of [["matches_reference", exact], ["matches_other", other]]) {
        await base.evaluate((el, family) => el.style.setProperty("font-family", family, "important"), family);
        await page.evaluate(() => document.fonts.ready);
        label[name] = original.equals(await capture());
      }
      await base.evaluate((el, style) => { if (style === null) el.removeAttribute("style"); else el.setAttribute("style", style); }, previous);
      label.reference = exact;
    }
    await page.locator('.mermaid-figure').screenshot({path:process.argv[1]});
      return labels;
    }
    await renderDailyReport(browser, input, process.argv[2], 8);
    console.log(JSON.stringify(evidence));
  } finally { await browser.close(); }
})().catch(err => {console.error(err); process.exitCode=1;});
"""
    target = evidence_dir() or tmp_path
    result = subprocess.run([str(service.NODE), "-e", script, str(target / "mermaid-native-svg.png"), str(tmp_path)],
                            cwd=ROOT, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    evidence = json.loads(result.stdout)
    if evidence_dir():
        (target / "mermaid-native-fonts.json").write_text(json.dumps(evidence, ensure_ascii=False, indent=2))
    assert {row["value"] for row in evidence} == {"⚠", "😀", "1️⃣", "0123456789"}, evidence
    for row in evidence:
        assert row["fits"], row
        assert row["matches_reference"] and not row["matches_other"], row
    assert next(row["sequence"] for row in evidence if row["value"] == "1️⃣")
