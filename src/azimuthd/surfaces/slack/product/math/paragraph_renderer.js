"use strict";

// Reuse the installed Markdown/KaTeX dependencies without changing its service.
const fs = require("fs");
const path = require("path");
const { createRequire } = require("module");
const { renderOptions } = require("./katex_options.js");
const { capturePlan } = require("./paragraph_captures.js");
let stage = "setup";

async function main() {
  const input = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
  if (!Array.isArray(input.paragraphs) || input.paragraphs.length < 1 || input.paragraphs.length > 20) {
    throw new Error("paragraph_limit");
  }
  const serviceRequire = createRequire(path.join(input.service_root, "package.json"));
  const { mathStyles } = serviceRequire("./markdown.js");
  const { fontStyles, sansFamily, monoFamily, markEmojiSequences } = require(path.join(input.font_source || input.service_root, "fonts.js"));
  const katex = serviceRequire("katex");
  const runtimeRequire = input.playwright_entrypoint ? createRequire(fs.realpathSync(input.playwright_entrypoint)) : serviceRequire;
  const { chromium } = runtimeRequire("playwright-core");
  const paragraphs = input.paragraphs.map(entry => {
    if (typeof entry.html !== "string" || typeof entry.prose !== "string" ||
        typeof entry.source !== "string" ||
        !Array.isArray(entry.formulas) || !entry.formulas.length) {
      throw new Error("invalid_paragraph_input");
    }
    let count = 0;
    const html = entry.html.replace(/(<(?:span|div) class="math-node math-(?:inline|block)" data-math-slot="(\d+)">)(<\/(?:span|div)>)/g,
      (_match, opening, slot, closing) => {
        if (Number(slot) !== count || !entry.formulas[count]) throw new Error("unverified_paragraph_math");
        const formula = entry.formulas[count++];
        let rendered;
        try {
          rendered = katex.renderToString(formula.latex, renderOptions(formula.display));
        } catch (error) {
          if (error instanceof katex.ParseError) throw new Error("formula_invalid");
          throw error;
        }
        return opening + rendered + closing;
      });
    if (count !== entry.formulas.length) throw new Error("unverified_paragraph_math");
    return { html, prose: entry.prose };
  });
  let browser;
  let result;
  try {
    stage = "launch";
    browser = await chromium.launch({ executablePath: input.chromium, headless: true,
      args: ["--no-sandbox", "--disable-dev-shm-usage"] });
    stage = "page";
    const context = await browser.newContext({
      viewport: { width: 1200, height: 1100 }, deviceScaleFactor: 2, serviceWorkers: "block",
    });
    const page = await context.newPage();
    await page.route("**/*", route => route.abort());
    await page.setContent(`<!doctype html><html><head><meta charset="utf-8"><style>
      ${mathStyles()}
      ${fontStyles()}
      html,body { margin:0; background:white; color:#171717; }
      .paragraph { box-sizing:border-box; width:fit-content; max-width:880px; padding:12px 16px;
        font:24px/1.5 ${sansFamily};
        overflow-wrap:anywhere; }
      p { margin:0 0 12px; } .paragraph > :last-child { margin-bottom:0; }
      h1,h2,h3,h4,h5,h6 { font-size:1.15em; margin:0 0 12px; }
      a { color:#1264a3; text-decoration:underline; }
      ul,ol { margin:0 0 12px; padding-left:32px; }
      blockquote { margin:0 0 12px; padding-left:14px; border-left:3px solid #bbb; }
      pre,code { font-family:${monoFamily}; font-size:0.85em; background:#f4f4f4; }
      pre { padding:8px; white-space:pre-wrap; }
      table { border-collapse:collapse; width:100%; margin:0 0 12px; }
      th,td { border:1px solid #ccc; padding:6px 8px; text-align:left; }
      .math-block { margin:12px 0; } .katex-display { margin:12px 0; }
    </style></head><body>${paragraphs.map((entry, i) =>
      `<div class="paragraph" id="paragraph-${i}">${entry.html}</div>`).join("")}</body></html>`);
    await page.evaluate(markEmojiSequences, "body");
    await page.evaluate(() => document.fonts.ready);
    const images = [], groups = [];
    for (let index = 0; index < input.paragraphs.length; index++) {
      stage = "layout";
      const locator = page.locator(`#paragraph-${index}`);
      // The CSS width is a preferred prose layout, not a mathematical-content limit.
      // Expand the whole structure until formulas and real containers fit; this
      // leaves LaTeX, font size, table cells, lists and surrounding prose intact.
      const expanded = await locator.evaluate(element => {
        for (;;) {
          const bounds = element.getBoundingClientRect();
          let extra = Math.max(0, element.scrollWidth - element.clientWidth);
          for (const node of element.querySelectorAll(".math-node")) {
            const visual = node.querySelector(".katex-html");
            const boxes = [...visual.children].map(el => el.getBoundingClientRect()).filter(r => r.width);
            let container = node.parentElement;
            while (container !== element && ["inline", "contents"].includes(getComputedStyle(container).display)) {
              container = container.parentElement;
            }
            const rect = container.getBoundingClientRect(), style = getComputedStyle(container);
            const left = rect.left + parseFloat(style.paddingLeft);
            const right = rect.right - parseFloat(style.paddingRight);
            extra = Math.max(extra, left - Math.min(...boxes.map(r => r.left)),
              Math.max(...boxes.map(r => r.right)) - right);
          }
          if (extra <= 1) return {};
          element.style.maxWidth = "none";
          element.style.width = `${Math.ceil(bounds.width + extra + 1)}px`;
        }
      });
      if (expanded.error) throw new Error(expanded.error);
      const measured = await locator.evaluate((element, expected) => {
        const bounds = element.getBoundingClientRect();
        const math = [...element.querySelectorAll(".math-node")];
        const clone = element.cloneNode(true);
        clone.querySelectorAll(".math-node").forEach(node => node.remove());
        const expectedProse = document.createElement("div");
        expectedProse.innerHTML = expected.prose;
        const canonical = text => text.replace(/\s+/g, " ").trim();
        if (canonical(clone.textContent) !== canonical(expectedProse.textContent)) {
          return { error: "unverified_paragraph_text" };
        }
        if (math.length !== expected.formulas.length || math.some((node, i) =>
          node.querySelector("annotation")?.textContent !== expected.formulas[i].latex ||
          !node.querySelector(".katex-html") || node.querySelector(".katex-error"))) {
          return { error: "unverified_paragraph_math" };
        }
        for (const node of math) {
          const visual = node.querySelector(".katex-html");
          const boxes = [...visual.children].map(el => el.getBoundingClientRect()).filter(r => r.width);
          let container = node.parentElement;
          while (container !== element && ["inline", "contents"].includes(getComputedStyle(container).display)) {
            container = container.parentElement;
          }
          const rect = container.getBoundingClientRect(), style = getComputedStyle(container);
          if (Math.min(...boxes.map(r => r.left)) < rect.left + parseFloat(style.paddingLeft) - 1 ||
              Math.max(...boxes.map(r => r.right)) > rect.right - parseFloat(style.paddingRight) + 1) {
            return { error: "formula_too_wide" };
          }
        }
        // Every visible prose glyph must fit the screenshot, including code/table cells.
        const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
        let node;
        while ((node = walker.nextNode())) {
          if (node.parentElement.closest(".math-node") || !node.textContent.trim()) continue;
          const range = document.createRange(); range.selectNodeContents(node);
          for (const rect of range.getClientRects()) {
            if (rect.left < bounds.left - 1 || rect.right > bounds.right + 1 ||
                rect.top < bounds.top - 1 || rect.bottom > bounds.bottom + 1) {
              return { error: "paragraph_text_overflow" };
            }
          }
        }
        if (element.scrollWidth > element.clientWidth + 1) return { error: "paragraph_too_wide" };
        return { width: bounds.width, height: bounds.height };
      }, { ...input.paragraphs[index], prose: paragraphs[index].prose, max_pixels: input.max_pixels });
      if (measured.error) throw new Error(measured.error);
      const captures = await locator.evaluate(capturePlan, input.max_pixels);
      if (captures.error) throw new Error(captures.error);
      const first = captures[0], last = captures.at(-1);
      const captureBounds = { x: first.x, y: first.y, width: first.width,
        height: last.y + last.height - first.y };
      // DOM scroll dimensions round fractional content extents to integers.
      // capturePlan encloses them with ceil instead. Playwright intersects a
      // fullPage clip with the scroll dimensions, which otherwise trims the
      // last CSS pixel off some final structures. Extend only the blank root
      // canvas, not the paragraph layout, so every declared clip exists.
      await page.evaluate(bounds => {
        const root = document.documentElement;
        root.style.minWidth = `${Math.max(root.scrollWidth, bounds.x + bounds.width)}px`;
        root.style.minHeight = `${Math.max(root.scrollHeight, bounds.y + bounds.height)}px`;
      }, captureBounds);
      // Content was checked against the request in the live DOM. Echoing it
      // back only duplicates the input and can exhaust the metadata budget.
      groups.push({ index,
        page_count: captures.length, capture_bounds: captureBounds });
      stage = "capture";
      for (let pageIndex = 0; pageIndex < captures.length; pageIndex++) {
        const name = `paragraph-${index + 1}-${pageIndex + 1}.png`;
        const clip = captures[pageIndex];
        // fullPage selects document coordinates beyond the viewport; clip still
        // bounds the raster allocation. Without it Playwright trims wide/tall
        // clips to the viewport instead of capturing their complete content.
        const png = await page.screenshot({ path: path.join(input.output_dir, name),
          type: "png", fullPage: true, clip });
        images.push({ name, index, page: pageIndex, clip,
          width: png.readUInt32BE(16), height: png.readUInt32BE(20) });
      }
    }
    result = { renderer: "paragraph", version: 2,
      math_preserved: true, text_preserved: true, overflow_checked: true,
      paragraphs: groups, images };
  } finally {
    if (result) stage = "close";
    if (browser) await browser.close();
  }
  process.stdout.write(JSON.stringify(result));
}

main().catch(error => {
  const message = error.code || error.message;
  const code = error.name === "TimeoutError" ? "render_timeout" :
    /^[a-z_]{1,80}$/.test(message) ? message : "paragraph_renderer_failed";
  process.stdout.write(JSON.stringify({ error: code, stage:
    code === "paragraph_renderer_failed" || code === "render_timeout" ? stage : undefined }));
  process.exitCode = 1;
});
