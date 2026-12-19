"""Regress lossless, ordered captures of the paginated static document."""
import json
import os
import subprocess

from PIL import Image, ImageChops
import pytest

from azimuthd.core.capabilities.media.rendering.service_assets import app as service
from test_markdown import ROOT, REAL_BROWSER


@pytest.mark.skipif(not REAL_BROWSER, reason='requires the existing Chromium runtime')
@pytest.mark.parametrize('width,height', [(1200, 2000), (1600, 900)])
def test_document_clips_match_locator_pixels_and_complete_code(tmp_path, width, height):
    markdown = '# 完整代码\n\n$x^2+1$\n\n```diff\n'
    code = ''.join(f'+ line {i:04d}  中文 👩‍💻  é    keep spaces\n' for i in range(320))
    markdown += code + '```\n\n末尾 $y=2$\n'
    source = tmp_path / 'input.json'
    source.write_text(json.dumps({'markdown': markdown, 'code': code, 'width': width, 'height': height}), encoding='utf-8')
    script = r'''
const fs = require('fs');
const { chromium } = require('playwright-core');
const { prepareMarkdown } = require('./markdown.js');
const { renderDailyReport } = require('./daily_report.js');
(async () => {
  const dir = process.argv[1];
  const raw = JSON.parse(fs.readFileSync(dir + '/input.json'));
  const input = { markdown: raw.markdown, title: '完整代码', resources: [], charts: [], metadata: [], width: raw.width, max_width: 2400, page_height: raw.height, max_height: 2000, min_height: 128 };
  Object.assign(input, prepareMarkdown(input));
  const browser = await chromium.launch({ executablePath: process.env.RENDER_CHROMIUM, headless: true, args: ['--no-sandbox', '--allow-file-access-from-files', '--disable-dev-shm-usage'] });
  const newContext = browser.newContext.bind(browser);
  browser.newContext = async (...args) => {
    const context = await newContext(...args);
    const newCDPSession = context.newCDPSession.bind(context);
    context.newCDPSession = async (...args) => {
      const session = await newCDPSession(...args);
      const send = session.send.bind(session);
      session.send = async (method, params) => {
        if (method === 'Page.captureScreenshot' &&
            (params.clip.x !== 0 || params.clip.y !== 0 || params.captureBeyondViewport)) {
          throw new Error('capture depended on a document scroll or used an oversized surface');
        }
        return send(method, params);
      };
      return session;
    };
    const newPage = context.newPage.bind(context);
    let scrollStyle;
    context.newPage = async () => {
      const page = await newPage();
      const setContent = page.setContent.bind(page);
      page.setContent = async (...args) => {
        await setContent(...args);
        // Keep a non-instant scroll policy during the captures.
        scrollStyle = await page.addStyleTag({ content: 'html { scroll-behavior: smooth; }' });
        // Gradient rasterization rounds slightly differently at different
        // document offsets; compare foreground pixels, not gradient dithering.
        await page.addStyleTag({ content: '.page::before { background: none; }' });
      };
      return page;
    };
    const close = context.close.bind(context);
    context.close = async () => {
      const page = context.pages()[0];
      const contents = await page.locator('.page .content pre').allTextContents();
      if (contents.join('') !== raw.code) throw new Error('code whitespace/order lost');
      const count = await page.locator('.page').count();
      await scrollStyle.evaluate(style => style.remove());
      for (let index = 0; index < count; index += 1) {
        const footer = await page.locator('.page-foot').nth(index).textContent();
        if (footer !== `${index + 1} / ${count}`) throw new Error('wrong footer');
        await page.locator('.page').nth(index).screenshot({ path: dir + '/reference-' + index + '.png' });
      }
      await close();
    };
    return context;
  };
  try {
    const result = await renderDailyReport(browser, input, dir, 256);
    fs.writeFileSync(dir + '/result.json', JSON.stringify(result));
  } finally { await browser.close(); }
})().catch(error => { console.error(error); process.exitCode = 1; });
'''
    result = subprocess.run([str(service.NODE), '-e', script, str(tmp_path)], cwd=ROOT,
                            env={**os.environ, 'RENDER_CHROMIUM': str(service.CHROMIUM)},
                            capture_output=True, text=True, timeout=45)
    assert result.returncode == 0, result.stderr
    report = json.loads((tmp_path / 'result.json').read_text())
    assert report['evidence']['page_count'] > 3
    assert report['evidence']['text_preserved'] and report['evidence']['math_count'] == 2
    assert report['evidence']['overflow_checked'] and report['evidence']['math_preserved']
    assert report['evidence']['timings_ms']['capture'] > 0
    assert report['evidence']['timings_ms']['total'] >= report['evidence']['timings_ms']['capture']
    for reference in tmp_path.glob('reference-*.png'):
        index = int(reference.stem.split('-')[1])
        with Image.open(reference) as expected, Image.open(tmp_path / f'page-{index + 1:03d}.png') as actual:
            assert actual.size == expected.size
            assert ImageChops.difference(actual.convert('RGB'), expected.convert('RGB')).getbbox() is None
    assert report['evidence']['capture_viewport_checked']
