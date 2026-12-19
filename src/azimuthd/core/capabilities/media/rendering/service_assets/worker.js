#!/usr/bin/env node

"use strict";

const fs = require("fs");
const path = require("path");
const { fontStyles, monoFamily, markEmojiSequences } = require("./fonts.js");
const readline = require("readline");
const { createRequire } = require("module");

const chromiumPath = process.env.RENDER_CHROMIUM;
const playwrightEntrypoint = process.env.RENDER_PLAYWRIGHT_ENTRYPOINT;
if (!chromiumPath) throw new Error("renderer runtime paths are required");
const runtimeRequire = playwrightEntrypoint ? createRequire(fs.realpathSync(path.resolve(playwrightEntrypoint))) : require;
const { chromium } = runtimeRequire("playwright-core");
const { renderDailyReport, capturePages } = require("./daily_report.js");

const LAYOUTS = {
  1: {
    width: 1320,
    viewportHeight: 2040,
    pageHeight: 2040,
    css: `
      body { font-size: 27px; line-height: 1.48; }
      #source { width: 1320px; padding: 44px 48px 54px; }
      .page { width: 1320px; height: 2040px; padding: 46px 50px; }
      .page-head { padding-bottom: 24px; margin-bottom: 22px; }
      .title { font-size: 34px; }
      .subtitle, .page-number { font-size: 20px; }
      .content { height: 1870px; overflow: hidden; }
      .entry { padding: 13px 0 16px; }
      .command { grid-template-columns: 54px 254px minmax(0, 1fr); gap: 14px; }
      .state { font-size: 24px; padding-top: 2px; }
      .output { margin: 8px 0 0 322px; }
      .preview { margin: 13px 0 2px 322px; }
    `,
  },
  2: {
    width: 1280,
    viewportHeight: 2040,
    pageHeight: 720,
    maxPageHeight: 2040,
    shrinkToContent: true,
    css: `
      body { font-size: 24px; line-height: 1.42; }
      #source { width: 1280px; padding: 30px 38px 34px; }
      .page { display: flex; flex-direction: column; width: 1280px; height: 720px; padding: 30px 38px 34px; }
      .page-head { flex: 0 0 auto; padding-bottom: 14px; margin-bottom: 12px; }
      .title { font-size: 30px; }
      .subtitle, .page-number { font-size: 18px; }
      .content { flex: 1 1 auto; min-height: 0; overflow: hidden; }
      .entry { padding: 9px 0 11px; }
      .command { grid-template-columns: 46px 42px minmax(0, 1fr); gap: 12px; }
      .state { font-size: 22px; padding-top: 1px; }
      .output { margin: 6px 0 0 112px; }
      .preview { margin: 10px 0 2px 112px; }
    `,
  },
};

let browser;
let generation = 0;

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function imageDataUri(imagePath, mime) {
  return `data:${mime};base64,${fs.readFileSync(imagePath).toString("base64")}`;
}

function itemHtml(item) {
  const ok = item.outcome === "success";
  const output = item.output
    ? `<div class="output"><span>└─</span> ${escapeHtml(item.output)}</div>`
    : "";
  const preview = item.image
    ? `<div class="preview"><img src="${imageDataUri(item.image, item.image_mime)}" alt="viewed image"></div>`
    : "";
  return `<section class="entry" data-index="${escapeHtml(item.index)}">
    <div class="command"><span class="index">${String(item.index).padStart(2, "0")}</span><span class="state ${ok ? "ok" : "bad"}">${ok ? "✓" : "×"}</span><span class="text">${escapeHtml(item.command)}</span></div>
    ${output}${preview}
  </section>`;
}

function buildHtml(trace, layout) {
  const items = trace.items.map(itemHtml).join("");
  return `<!doctype html><html><head><meta charset="utf-8"><style>
    ${fontStyles()}
    * { box-sizing: border-box; }
    html, body { margin: 0; background: #0b0f14; color: #d7e0e8; }
    body { font-family: ${monoFamily}; }
    .page { background: #10161d; overflow: hidden; border: 1px solid #26313d; }
    .page + .page { margin-top: 24px; }
    .page-head { display: flex; align-items: baseline; justify-content: space-between; border-bottom: 1px solid #2a3541; }
    .title { color: #7ee787; font-weight: 700; }
    .subtitle, .page-number { color: #7d8996; }
    .entry { border-bottom: 1px solid #202a34; break-inside: avoid; }
    .command { display: grid; align-items: start; }
    .index { color: #64748b; }
    .state { white-space: nowrap; }
    .state.ok { color: #7ee787; }
    .state.bad { color: #ff7b72; }
    .text { color: #e6edf3; overflow-wrap: anywhere; word-break: break-word; }
    .output { color: #8b949e; overflow-wrap: anywhere; word-break: break-word; }
    .output span { color: #4f5b66; }
    .preview img { display: block; width: auto; max-width: 720px; max-height: 360px; border: 1px solid #33404d; border-radius: 8px; object-fit: contain; background: #080b0f; }
    ${layout.css}
  </style></head><body><div id="source">
    <header class="page-head"><div><div class="title">${escapeHtml(trace.title)}</div><div class="subtitle">${escapeHtml(trace.subtitle)}</div></div><div class="page-number">preview</div></header>
    <main id="items">${items}</main>
  </div><div id="pages"></div></body></html>`;
}

function paginationScript({ limit, baseHeight, maxHeight, shrinkToContent }) {
  const source = document.querySelector("#source");
  const header = source.querySelector(".page-head");
  const entries = [...source.querySelectorAll(".entry")];
  const pagesRoot = document.querySelector("#pages");
  const makePage = (number) => {
    const pageNode = document.createElement("article");
    pageNode.className = "page";
    pageNode.style.height = `${baseHeight}px`;
    const head = header.cloneNode(true);
    head.querySelector(".page-number").textContent = `page ${String(number).padStart(2, "0")}`;
    const content = document.createElement("main");
    content.className = "content";
    pageNode.append(head, content);
    pagesRoot.appendChild(pageNode);
    return { pageNode, content };
  };
  const growSingleEntryPage = (target) => {
    if (maxHeight === baseHeight || target.content.children.length !== 1 || target.content.scrollHeight <= target.content.clientHeight) return;
    const overflow = target.content.scrollHeight - target.content.clientHeight;
    const currentHeight = target.pageNode.getBoundingClientRect().height;
    target.pageNode.style.height = `${Math.min(maxHeight, Math.ceil(currentHeight + overflow + 2))}px`;
  };
  let number = 1;
  let current = makePage(number);
  for (const entry of entries) {
    const clone = entry.cloneNode(true);
    current.content.appendChild(clone);
    if (current.content.scrollHeight <= current.content.clientHeight) continue;
    if (current.content.children.length === 1) {
      growSingleEntryPage(current);
      if (current.content.scrollHeight > current.content.clientHeight) {
        throw new Error(maxHeight === baseHeight ? "single entry exceeds one page" : "single entry exceeds maximum page height");
      }
      continue;
    }
    current.content.removeChild(clone);
    number += 1;
    if (number > limit) throw new Error(`trace exceeds ${limit} pages`);
    current = makePage(number);
    current.content.appendChild(clone);
    growSingleEntryPage(current);
    if (current.content.scrollHeight > current.content.clientHeight) {
      throw new Error(maxHeight === baseHeight ? "single entry exceeds one page" : "single entry exceeds maximum page height");
    }
  }
  source.remove();
  const pages = [...pagesRoot.querySelectorAll(".page")];
  if (shrinkToContent) {
    for (const node of pages) {
      if (node.getBoundingClientRect().height > baseHeight) continue;
      const content = node.querySelector(".content");
      const lastEntry = content.lastElementChild;
      if (!lastEntry) continue;
      const pageBox = node.getBoundingClientRect();
      const pageStyle = getComputedStyle(node);
      const bottomPadding = Number.parseFloat(pageStyle.paddingBottom) || 0;
      const bottomBorder = Number.parseFloat(pageStyle.borderBottomWidth) || 0;
      const contentBottom = lastEntry.getBoundingClientRect().bottom - pageBox.top;
      const contentHeight = Math.ceil(contentBottom + bottomPadding + bottomBorder);
      node.style.height = `${Math.min(baseHeight, contentHeight)}px`;
      if (content.scrollHeight > content.clientHeight) {
        throw new Error("content-height page clipped after shrink");
      }
    }
  }
  return pages.map((node) => ({
    width: Math.round(node.getBoundingClientRect().width),
    height: Math.round(node.getBoundingClientRect().height),
    indexes: [...node.querySelectorAll(".entry")].map((entry) => Number(entry.dataset.index)),
  }));
}

function assertContained(child, parent) {
  const resolved = fs.realpathSync(child);
  const root = fs.realpathSync(parent);
  if (resolved !== root && !resolved.startsWith(root + path.sep)) throw new Error("path escapes request root");
  return resolved;
}

async function launch() {
  browser = await chromium.launch({
    headless: true,
    executablePath: chromiumPath,
    args: ["--no-sandbox", "--disable-dev-shm-usage"],
  });
  generation += 1;
  browser.on("disconnected", () => {
    browser = undefined;
    send({ type: "browser_state", ready: false, generation });
  });
}

async function render(frame) {
  if (["daily-report", "markdown"].includes(frame.renderer) && frame.version === 1) {
    if (!browser || !browser.isConnected()) await launch();
    const inputPath = fs.realpathSync(frame.input_path);
    const requestRoot = path.dirname(inputPath);
    const outputDir = assertContained(frame.output_dir, requestRoot);
    const input = JSON.parse(fs.readFileSync(inputPath, "utf8"));
    for (const resource of input.resources) resource.path = assertContained(resource.path, requestRoot);
    if (frame.renderer === "markdown") {
      const { prepareMarkdown } = require("./markdown.js");
      Object.assign(input, prepareMarkdown(input));
    }
    const result = await renderDailyReport(browser, input, outputDir, frame.max_pages);
    return { status: "ok", ...result, generation, rss: process.memoryUsage().rss };
  }
  const layout = LAYOUTS[frame.version];
  if (frame.renderer !== "tool-trace" || !layout) throw new Error("unknown renderer");
  if (!browser || !browser.isConnected()) await launch();
  const inputPath = fs.realpathSync(frame.input_path);
  const requestRoot = path.dirname(inputPath);
  const outputDir = assertContained(frame.output_dir, requestRoot);
  const trace = JSON.parse(fs.readFileSync(inputPath, "utf8"));
  for (const item of trace.items) {
    if (item.image) assertContained(item.image, requestRoot);
  }
  const context = await browser.newContext({
    viewport: { width: layout.width, height: layout.viewportHeight },
    deviceScaleFactor: 1, serviceWorkers: "block",
  });
  try {
    const page = await context.newPage();
    await page.route("**/*", route => route.abort());
    await page.setContent(buildHtml(trace, layout), { waitUntil: "load" });
    await page.evaluate(markEmojiSequences, "body");
    await page.evaluate(async () => { await document.fonts.ready; });
    const dimensions = await page.evaluate(paginationScript, {
      limit: frame.max_pages,
      baseHeight: layout.pageHeight,
      maxHeight: layout.maxPageHeight ?? layout.pageHeight,
      shrinkToContent: layout.shrinkToContent ?? false,
    });
    const captures = await capturePages(context, page, outputDir);
    const pages = captures.map((capture, index) => ({ ...capture, ...dimensions[index] }));
    return { status: "ok", pages, generation, rss: process.memoryUsage().rss };
  } finally {
    await context.close();
  }
}

function send(message) {
  process.stdout.write(JSON.stringify(message) + "\n");
}

function renderErrorCode(error) {
  const message = String(error && error.message ? error.message : error);
  if (/trace exceeds \d+ pages/.test(message)) return "too_many_pages";
  if (/single entry exceeds (one page|maximum page height)/.test(message)) {
    return "item_too_tall";
  }
  if (message.includes("content-height page clipped after shrink")) return "layout_overflow";
  if (message.includes("unknown renderer")) return "unsupported_renderer";
  if (message.includes("path escapes request root")) return "invalid_worker_input";
  return "render_failed";
}

async function main() {
  await launch();
  send({ type: "ready", generation });
  const input = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  let queue = Promise.resolve();
  input.on("line", (line) => {
    queue = queue.then(async () => {
      let frame;
      try {
        frame = JSON.parse(line);
        const result = await render(frame);
        send({ id: frame.id, ...result });
      } catch (error) {
        process.stderr.write(`render worker error: ${error.stack || error}\n`);
        const restart = !browser || !browser.isConnected();
        const boundedLayoutError = frame?.renderer === "markdown" &&
          /daily_report_(page_limit|block_cannot_fit|image_cannot_fit)/.test(error.message);
        const code = frame?.renderer === "markdown" && error.code ? error.code :
          (boundedLayoutError ? (error.message.includes("page_limit") ? "markdown_page_limit" : "markdown_block_cannot_fit") : renderErrorCode(error));
        send({ id: frame && frame.id, status: "error", error: code,
          details: frame?.renderer === "markdown" ? error.details || (boundedLayoutError ? { message: error.message } : undefined) : undefined, restart });
      }
    });
  });
  await new Promise((resolve) => input.once("close", resolve));
  await queue;
  if (browser) await browser.close();
}

main().catch((error) => {
  process.stderr.write(`${error.stack || error}\n`);
  process.exit(1);
});
