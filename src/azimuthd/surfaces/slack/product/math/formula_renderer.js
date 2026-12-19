"use strict";

// A bounded, one-shot tool using the installed renderer's locked dependencies.
// Only formula elements are photographed; prose never enters this process.
const fs = require("fs");
const path = require("path");
const { createRequire } = require("module");
const { renderOptions } = require("./katex_options.js");
let stage = "setup";

async function main() {
  const input = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
  if (!Array.isArray(input.formulas) || input.formulas.length < 1 || input.formulas.length > 20) {
    throw new Error("formula_limit");
  }
  const serviceRequire = createRequire(path.join(input.service_root, "package.json"));
  const katex = serviceRequire("katex");
  const { mathStyles } = serviceRequire("./markdown.js");
  const runtimeRequire = input.playwright_entrypoint ? createRequire(fs.realpathSync(input.playwright_entrypoint)) : serviceRequire;
  const { chromium } = runtimeRequire("playwright-core");
  const elements = input.formulas.map((formula, index) => {
    if (typeof formula.latex !== "string" || !formula.latex.trim() ||
        typeof formula.display !== "boolean") throw new Error("invalid_formula_input");
    let html;
    try {
      html = katex.renderToString(formula.latex, renderOptions(formula.display));
    } catch (error) {
      if (error instanceof katex.ParseError) throw new Error("formula_invalid");
      throw error;
    }
    return `<div class="row"><div class="formula" id="formula-${index}">${html}</div></div>`;
  }).join("");
  let browser;
  let result;
  try {
    stage = "launch";
    browser = await chromium.launch({
      executablePath: input.chromium, headless: true,
      args: ["--no-sandbox", "--disable-dev-shm-usage"],
    });
    stage = "page";
    const context = await browser.newContext({
      viewport: { width: 1200, height: 900 }, deviceScaleFactor: 2,
    });
    const page = await context.newPage();
    // KaTeX fonts are embedded in the shared stylesheet. No network resources.
    await page.route("**/*", route => route.abort());
    await page.setContent(`<!doctype html><html><head><meta charset="utf-8"><style>
      ${mathStyles()}
      html,body { margin:0; background:white; color:#171717; }
      body { font-size:24px; }
      .row { display:block; width:max-content; }
      .formula { display:inline-block; padding:10px 12px; background:white; }
      .katex-display { margin:0; text-align:left; }
    </style></head><body>${elements}</body></html>`);
    await page.evaluate(() => document.fonts.ready);
    const images = [];
    for (let index = 0; index < input.formulas.length; index++) {
      stage = "layout";
      const locator = page.locator(`#formula-${index}`);
      const measured = await locator.evaluate(element => {
        const rect = element.getBoundingClientRect();
        return { width: rect.width, height: rect.height,
          latex: element.querySelector("annotation")?.textContent,
          math: !!element.querySelector(".katex-html"),
          error: !!element.querySelector(".katex-error") };
      });
      if (!measured.math || measured.error || measured.latex !== input.formulas[index].latex) {
        throw new Error("unverified_formula");
      }
      // Preserve the old maximum raster allocation, not its arbitrary aspect ratio.
      if (Math.ceil(measured.width * 2) * Math.ceil(measured.height * 2) > input.max_pixels) {
        throw new Error("formula_image_pixel_budget");
      }
      const name = `formula-${index + 1}.png`;
      stage = "capture";
      const png = await locator.screenshot({ path: path.join(input.output_dir, name), type: "png" });
      images.push({ name, index,
        width: png.readUInt32BE(16), height: png.readUInt32BE(20) });
    }
    result = { renderer: "formula", version: 2,
      math_preserved: true, overflow_checked: true, images };
  } finally {
    if (result) stage = "close";
    if (browser) await browser.close();
  }
  process.stdout.write(JSON.stringify(result));
}

main().catch(error => {
  const code = error.name === "TimeoutError" ? "render_timeout" :
    /^[a-z_]{1,80}$/.test(error.message) ? error.message : "formula_renderer_failed";
  process.stdout.write(JSON.stringify({ error: code, stage:
    code === "formula_renderer_failed" || code === "render_timeout" ? stage : undefined }));
  process.exitCode = 1;
});
