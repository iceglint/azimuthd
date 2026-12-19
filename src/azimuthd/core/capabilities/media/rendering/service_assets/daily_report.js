"use strict";

const fs = require("fs");
const path = require("path");
const { fontStyles, sansFamily, monoFamily, markEmojiSequences } = require("./fonts.js");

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

function chartHtml(chart) {
  const series = new Map(chart.series.map((item) => [item.key, item]));
  const legend = chart.series.map((item) =>
    `<span class="legend-item"><i style="--series-color:${item.color}"></i>${escapeHtml(item.label)}</span>`
  ).join("");
  const scale = Number(chart.scale_max);
  const rows = chart.rows.map((row) => {
    const values = row.values.map((value) => {
      const item = series.get(value.series);
      if (value.value === null) {
        return `<div class="bar-value missing"><div class="bar-label"><span>${escapeHtml(item.label)}</span><strong>未知</strong></div><div class="missing-reason">${escapeHtml(value.missing_reason)}</div></div>`;
      }
      const numeric = Number(value.value);
      const percentage = scale > 0 ? Math.max(0, Math.min(100, numeric / scale * 100)) : 0;
      return `<div class="bar-value" data-series="${escapeHtml(value.series)}" data-value="${escapeHtml(value.value)}">
        <div class="bar-label"><span>${escapeHtml(item.label)}</span><strong>${escapeHtml(value.display)} ${escapeHtml(chart.unit)}</strong></div>
        <div class="bar-track"><i style="--series-color:${item.color};width:${percentage}%"></i></div>
      </div>`;
    }).join("");
    const details = row.details.length
      ? `<div class="row-details">${row.details.map((item) => `<span><b>${escapeHtml(item.label)}</b>${escapeHtml(item.value)}</span>`).join("")}</div>`
      : "";
    return `<section class="chart-row" data-row="${row.index}"><div class="row-title"><span>${String(row.index).padStart(2, "0")}</span>${escapeHtml(row.label)}</div>${values}${details}</section>`;
  }).join("");
  return `<section class="bar-chart" data-chart="${escapeHtml(chart.id)}">
    <div class="chart-head">
      <h2>${escapeHtml(chart.title)}</h2>
      ${chart.description ? `<p>${escapeHtml(chart.description)}</p>` : ""}
      <div class="scale">统一尺度：0–${escapeHtml(chart.scale_display)} ${escapeHtml(chart.unit)}</div>
      <div class="legend">${legend}</div>
    </div>
    <div class="chart-rows">${rows}</div>
  </section>`;
}

function buildHtml(input) {
  const basePageHeight = input.page_height || input.max_height;
  const metadata = input.metadata.map((item) => `<span><b>${escapeHtml(item.label)}</b>${escapeHtml(item.value)}</span>`).join("");
  return `<!doctype html><html><head><meta charset="utf-8"><style>
    ${fontStyles()}
    * { box-sizing: border-box; }
    html, body { margin: 0; background: #e8efef; color: #173848; }
    body { font-family: ${sansFamily}; font-size: 25px; line-height: 1.62; }
    #source { width: ${input.width - 104}px; }
    #pages { width: ${input.width}px; }
    .page { position: relative; width: ${input.width}px; height: ${basePageHeight}px; overflow: hidden; padding: 48px 52px 38px; background: #fbfaf6; display: flex; flex-direction: column; }
    .page::before { content: ""; position: absolute; inset: 0; pointer-events: none; background: linear-gradient(28deg, transparent 0 65%, rgba(80,145,151,.10) 65% 75%, transparent 75%), linear-gradient(150deg, rgba(82,137,168,.09) 0 15%, transparent 15%); }
    .page + .page { margin-top: 16px; }
    .page-head, .content, .page-foot { position: relative; z-index: 1; }
    .page-head { flex: 0 0 auto; border-bottom: 1px solid #b8cfcc; padding-bottom: 14px; margin-bottom: 22px; }
    .running-title { color: #39788a; font-size: 22px; letter-spacing: .02em; }
    .metadata { display: flex; flex-wrap: wrap; gap: 8px 24px; color: #597887; font-size: 19px; margin-top: 4px; }
    .metadata span { display: inline-flex; gap: 7px; }
    .metadata b { color: #2d6574; font-weight: 500; }
    .content { flex: 1 1 auto; min-height: 0; display: flow-root; }
    .page-foot { flex: 0 0 42px; padding-top: 12px; color: #66808b; font-size: 18px; }
    h1, h2, h3, h4, h5, h6 { color: #16485c; line-height: 1.34; margin: 16px 0 14px; break-after: avoid; }
    h1 { font-size: 42px; } h2 { font-size: 31px; border-left: 5px solid #69a79b; padding-left: 14px; } h3 { font-size: 28px; }
    p, pre, table, ul, ol, blockquote, figure { margin: 0 0 18px; }
    p, li, td, th { overflow-wrap: anywhere; }
    ul, ol { padding-left: 38px; }
    blockquote { margin-left: 0; padding: 8px 0 8px 20px; border-left: 4px solid #8dbab1; color: #446675; }
    pre { white-space: pre-wrap; overflow-wrap: anywhere; background: #edf3f2; border-left: 4px solid #75a8a0; padding: 17px 19px; font-size: 22px; line-height: 1.52; }
    code { font-family: ${monoFamily}; }
    table { width: 100%; border-collapse: collapse; table-layout: fixed; font-size: 21px; }
    th, td { border: 1px solid #afc9c6; padding: 9px 11px; text-align: left; vertical-align: top; }
    th { background: #e5efed; color: #215a69; }
    hr { border: 0; border-top: 1px solid #bed1ce; margin: 22px 0; }
    a { color: #26748b; text-decoration: none; }
    .cell-block { padding: 10px 0; border-bottom: 1px solid #cbdad8; }
    .cell-block::before { content: attr(data-label); display: block; color: #277082; font-size: 19px; font-weight: 700; }
    .resource-figure { break-inside: avoid; border: 1px solid #c5d7d4; background: rgba(255,255,255,.65); padding: 14px; }
    .resource-figure img { display: block; max-width: 100%; max-height: 1250px; margin: auto; object-fit: contain; }
    .resource-figure figcaption { color: #607985; font-size: 19px; margin-top: 9px; }
    .bar-chart { margin: 8px 0 22px; }
    .chart-head { border-top: 2px solid #8fbab3; padding-top: 20px; margin-bottom: 8px; }
    .chart-head h2 { margin-top: 0; }
    .chart-head p, .scale { color: #5c7b88; font-size: 20px; margin: 0 0 8px; }
    .legend { display: flex; flex-wrap: wrap; gap: 8px 18px; color: #426c7a; font-size: 19px; margin: 10px 0 12px; }
    .legend-item { display: inline-flex; align-items: center; gap: 7px; }
    .legend-item i { width: 15px; height: 15px; border-radius: 50%; background: var(--series-color); }
    .continued-mark { color: #67818b; font-size: 18px; margin-left: 10px; font-weight: 400; }
    .chart-row { break-inside: avoid; border-bottom: 1px solid #ccdad7; padding: 15px 0 17px; }
    .row-title { display: flex; gap: 17px; align-items: baseline; color: #183d4c; font-size: 27px; font-weight: 700; }
    .row-title span { color: #527987; min-width: 36px; font-size: 21px; }
    .bar-value { margin-top: 8px; }
    .bar-label { display: flex; justify-content: space-between; gap: 20px; color: #44707d; font-size: 19px; }
    .bar-label strong { color: #173c4d; font-size: 21px; font-weight: 500; text-align: right; }
    .bar-track { height: 17px; margin-top: 4px; background: #e8eeec; border-radius: 2px; overflow: hidden; }
    .bar-track i { display: block; height: 100%; background: var(--series-color); }
    .missing { border-left: 3px solid #c7b07c; padding-left: 12px; }
    .missing-reason { color: #7a6a47; font-size: 18px; }
    .row-details { display: flex; flex-wrap: wrap; gap: 3px 22px; color: #5b7884; font-size: 18px; margin-top: 7px; }
    .row-details span { display: inline-flex; gap: 6px; }
    .row-details b { font-weight: 500; color: #397080; }
  </style></head><body>
    <header id="header-template"><div class="running-title">${escapeHtml(input.title)}</div>${metadata ? `<div class="metadata">${metadata}</div>` : ""}</header>
    <div id="source">${input.html}</div><div id="pages"></div>
  </body></html>`;
}

function paginationScript({ maxPages, pageHeight, maxHeight, minHeight }) {
  const baseHeight = pageHeight || maxHeight;
  const source = document.querySelector("#source");
  const headerTemplate = document.querySelector("#header-template");
  const root = document.querySelector("#pages");
  const canonicalText = (value) => value.replace(/\s+/gu, " ").trim();
  const original = canonicalText(source.textContent);
  const originalMath = [...source.querySelectorAll('.katex')].map(n => n.outerHTML);
  const placedText = [];
  let current;

  function fresh() {
    if (root.children.length >= maxPages) throw new Error("daily_report_page_limit");
    const page = document.createElement("article");
    page.className = "page";
    page.style.height = `${baseHeight}px`;
    const head = headerTemplate.cloneNode(true);
    head.removeAttribute("id");
    head.className = "page-head";
    const main = document.createElement("main");
    main.className = "content";
    const foot = document.createElement("footer");
    foot.className = "page-foot";
    page.append(head, main, foot);
    root.append(page);
    current = main;
    return main;
  }

  function trailingHeadings(main) {
    const headings = [];
    for (let node = main.lastElementChild; node && /^H[1-6]$/.test(node.tagName); node = node.previousElementSibling) {
      headings.unshift(node);
    }
    return headings;
  }

  // A page break is decided by actual layout, so keep trailing headings with
  // the content that caused that break. Do not guess from a text prefix.
  function nextPage() {
    const prior = current;
    const headings = trailingHeadings(prior);
    if (headings.length === prior.children.length && headings.length) {
      throw new Error("daily_report_block_cannot_fit");
    }
    fresh();
    current.append(...headings);
  }

  function fits(node) {
    current.append(node);
    const ok = current.scrollHeight <= current.clientHeight + 0.5 && node.getBoundingClientRect().bottom <= current.getBoundingClientRect().bottom + 0.5;
    node.remove();
    return ok;
  }

  function slice(node, start, end) {
    const clone = node.cloneNode(false);
    const walker = document.createTreeWalker(node, NodeFilter.SHOW_TEXT);
    let textNode;
    let position = 0;
    let first;
    let last;
    while ((textNode = walker.nextNode())) {
      const next = position + textNode.length;
      if (!first && start < next) first = [textNode, Math.max(0, start - position)];
      if (end <= next) { last = [textNode, Math.max(0, end - position)]; break; }
      position = next;
    }
    if (first && node.tagName === "OL") {
      const itemIndex = [...node.children].findIndex((child) => child.contains(first[0]));
      if (itemIndex >= 0) clone.start = (Number(node.getAttribute("start")) || 1) + itemIndex;
    }
    if (first && last) {
      const range = document.createRange();
      const fm = first[0].parentElement.closest('.math-inline, .katex');
      const lm = last[0].parentElement.closest('.math-inline, .katex');
      if (fm) range.setStartBefore(fm); else range.setStart(...first);
      if (lm) range.setEndAfter(lm); else range.setEnd(...last);
      clone.append(range.cloneContents());
    }
    return clone;
  }

  function placeTable(table) {
    const head = table.querySelector("thead");
    let active;
    function newTable(repeat) {
      active = table.cloneNode(false);
      if (repeat && head) {
        const clonedHead = head.cloneNode(true);
        clonedHead.dataset.repeated = "true";
        active.append(clonedHead);
      }
      current.append(active);
    }
    newTable(false);
    for (const child of [...table.childNodes]) {
      const rows = child.nodeType === 1 && ["THEAD", "TBODY", "TFOOT"].includes(child.tagName) ? [...child.childNodes] : [child];
      for (const row of rows) {
        const container = child.nodeType === 1 && ["THEAD", "TBODY", "TFOOT"].includes(child.tagName) ? child.cloneNode(false) : null;
        const piece = container || row.cloneNode(false);
        if (container) piece.append(row.cloneNode(true)); else piece.textContent = row.textContent;
        active.append(piece);
        if (current.scrollHeight <= current.clientHeight + 0.5) { placedText.push(row.textContent); continue; }
        piece.remove();
        const prior = current;
        const priorTable = active;
        if (!active.childNodes.length) active.remove();
        const headings = trailingHeadings(prior);
        nextPage();
        newTable(true);
        active.append(piece);
        if (current.scrollHeight <= current.clientHeight + 0.5) { placedText.push(row.textContent); continue; }
        piece.remove();
        prior.append(...headings);
        current.parentElement.remove();
        current = prior;
        active = priorTable;
        const blocks = document.createElement("div");
        let cellIndex = 0;
        for (const cell of [...row.childNodes]) {
          const block = document.createElement("div");
          if (cell.nodeType === 1) {
            block.className = "cell-block";
            block.dataset.label = head?.querySelectorAll("th")[cellIndex]?.textContent || `列 ${cellIndex + 1}`;
            cellIndex += 1;
          }
          block.append(...[...cell.childNodes].map((node) => node.cloneNode(true)));
          if (cell.nodeType === 3) block.textContent = cell.textContent;
          blocks.append(block);
        }
        place(blocks);
        newTable(true);
      }
    }
    if (active && [...active.childNodes].every((node) => node.nodeType === 3 ? !node.textContent.trim() : node.dataset.repeated === "true")) active.remove();
  }

  function placeChart(chart) {
    const head = chart.querySelector(".chart-head");
    const rows = [...chart.querySelectorAll(":scope > .chart-rows > .chart-row")];
    placedText.push(head.textContent);
    let activeRows;
    function newChart(repeat) {
      const shell = chart.cloneNode(false);
      const clonedHead = head.cloneNode(true);
      if (repeat) {
        const mark = document.createElement("span");
        mark.className = "continued-mark";
        mark.textContent = "续";
        clonedHead.querySelector("h2")?.append(mark);
        clonedHead.dataset.repeated = "true";
      }
      activeRows = document.createElement("div");
      activeRows.className = "chart-rows";
      shell.append(clonedHead, activeRows);
      current.append(shell);
      return shell;
    }
    let shell = newChart(false);
    if (rows.length && !fitsTogether(shell, rows[0]) && current.childNodes.length > 1) {
      shell.remove();
      nextPage();
      shell = newChart(false);
    }
    for (const row of rows) {
      const clone = row.cloneNode(true);
      activeRows.append(clone);
      if (current.scrollHeight <= current.clientHeight + 0.5) { placedText.push(row.textContent); continue; }
      clone.remove();
      if (!activeRows.children.length) shell.remove();
      nextPage();
      shell = newChart(true);
      activeRows.append(clone);
      if (current.scrollHeight > current.clientHeight + 0.5) throw new Error("daily_report_chart_row_cannot_fit");
      placedText.push(row.textContent);
    }
  }

  function fitsTogether(existing, next) {
    const clone = next.cloneNode(true);
    existing.querySelector(".chart-rows")?.append(clone);
    const ok = current.scrollHeight <= current.clientHeight + 0.5;
    clone.remove();
    return ok;
  }

  function place(node) {
    if (current.dataset.sealed === "true") fresh();
    if (node.nodeType === Node.TEXT_NODE) {
      const span = document.createElement("span");
      span.textContent = node.textContent;
      node = span;
    }
    if (node.classList?.contains("bar-chart")) { placeChart(node); return; }
    if (fits(node)) { current.append(node); placedText.push(node.textContent); return; }
    if (node.tagName === "TABLE") { placeTable(node); return; }
    if (current.childNodes.length) {
      const prior = current;
      const headings = trailingHeadings(prior);
      // If only headings are present, moving to an identical empty page
      // cannot help; split the following content on this page instead.
      if (headings.length !== prior.children.length) {
        fresh();
        current.append(...headings);
        if (fits(node)) { current.append(node); placedText.push(node.textContent); return; }
        prior.append(...headings);
        current.parentElement.remove();
        current = prior;
      }
    }
    if (node.matches?.(".resource-figure, .math-block, .mermaid-figure")) {
      if (maxHeight > baseHeight) {
        const prior = current;
        const headings = trailingHeadings(prior);
        const moved = headings.length !== prior.children.length;
        if (moved) {
          fresh();
          current.append(...headings);
        }
        current.parentElement.style.height = `${maxHeight}px`;
        current.parentElement.dataset.grown = "true";
        if (fits(node)) {
          current.append(node);
          current.dataset.sealed = "true";
          placedText.push(node.textContent);
          return;
        }
        if (moved) {
          prior.append(...headings);
          current.parentElement.remove();
          current = prior;
        } else {
          current.parentElement.style.height = `${baseHeight}px`;
          delete current.parentElement.dataset.grown;
        }
      }
      throw new Error("daily_report_image_cannot_fit");
    }
    const text = node.textContent;
    const mathRanges = [];
    let cursor = 0;
    function scan(n) {
      if (n.nodeType === Node.TEXT_NODE) { cursor += n.length; return; }
      if (n.matches?.('.math-inline, .katex')) { mathRanges.push([cursor, cursor + n.textContent.length]); cursor += n.textContent.length; return; }
      for (const child of n.childNodes) scan(child);
    }
    scan(node);
    let offsets = [0];
    for (const { segment } of new Intl.Segmenter("zh", { granularity: "grapheme" }).segment(text)) offsets.push(offsets.at(-1) + segment.length);
    offsets = offsets.filter(p => !mathRanges.some(([a,b]) => p > a && p < b));
    let at = 0;
    while (at < offsets.length - 1) {
      let low = at + 1;
      let high = offsets.length - 1;
      let best = at;
      while (low <= high) {
        const middle = (low + high) >> 1;
        if (fits(slice(node, offsets[at], offsets[middle]))) { best = middle; low = middle + 1; } else high = middle - 1;
      }
      if (best === at) {
        if (current.childNodes.length && trailingHeadings(current).length !== current.children.length) { nextPage(); continue; }
        if (maxHeight > baseHeight && current.parentElement.dataset.grown !== "true") {
          current.parentElement.style.height = `${maxHeight}px`;
          current.parentElement.dataset.grown = "true";
          continue;
        }
        throw new Error("daily_report_block_cannot_fit");
      }
      if (node.tagName === "PRE" && best < offsets.length - 1) {
        const newline = text.lastIndexOf("\n", offsets[best] - 1);
        const boundary = offsets.indexOf(newline + 1);
        if (newline >= offsets[at] && boundary > at) best = boundary;
      } else if (best < offsets.length - 1) {
        const prefix = text.slice(offsets[at], offsets[best]);
        const gap = Math.max(prefix.lastIndexOf(" "), prefix.lastIndexOf("\n"));
        const boundary = offsets.indexOf(offsets[at] + gap + 1);
        if (gap > 0 && prefix.length - gap < 100 && boundary > at) best = boundary;
      }
      if (node.tagName !== 'PRE' && best < offsets.length - 1) {
        const prefix = text.slice(offsets[at], offsets[best]);
        const stop = Math.max(...['。','；','！','？'].map(mark => prefix.lastIndexOf(mark)));
        const boundary = offsets.indexOf(offsets[at] + stop + 1);
        if (stop >= 0 && prefix.length - stop < 160 && boundary > at) best = boundary;
      }
      const piece = slice(node, offsets[at], offsets[best]);
      current.append(piece);
      placedText.push(piece.textContent);
      at = best;
      if (at < offsets.length - 1) nextPage();
      else if (current.parentElement.dataset.grown === "true") current.dataset.sealed = "true";
    }
    if (!text && !fits(node)) throw new Error("daily_report_block_cannot_fit");
  }

  fresh();
  const nodes = [...source.childNodes];
  for (let index = 0; index < nodes.length; index += 1) {
    const node = nodes[index];
    if (node.nodeType === Node.TEXT_NODE && !node.textContent.trim()) {
      placedText.push(node.textContent);
      continue;
    }
    place(node.cloneNode(true));
  }
  if (canonicalText(placedText.join("")) !== original) throw new Error("daily_report_text_coverage_mismatch");
  if (!current.children.length && !current.textContent.trim() && root.children.length > 1) current.parentElement.remove();

  const pages = [...root.children];
  for (let index = 0; index < pages.length; index += 1) {
    const page = pages[index];
    const main = page.querySelector(".content");
    const last = main.lastElementChild;
    // Math glyphs (notably radicals) can extend below their CSS line box.
    // Keep their actual scroll extent when shrinking the last page.
    const lastBox = last?.getBoundingClientRect();
    const used = last ? Math.max(lastBox.bottom, lastBox.top + last.scrollHeight) - main.getBoundingClientRect().top : 0;
    const chrome = page.getBoundingClientRect().height - main.getBoundingClientRect().height;
    const ceiling = page.dataset.grown === "true" ? maxHeight : baseHeight;
    page.style.height = `${Math.min(ceiling, Math.max(minHeight, Math.ceil(chrome + used + 2)))}px`;
    page.querySelector(".page-foot").textContent = `${index + 1} / ${pages.length}`;
  }
  for (const page of pages) {
    const main = page.querySelector(".content");
    if (main.scrollHeight > main.clientHeight + 1) throw new Error("daily_report_vertical_overflow");
    if (/^H[1-6]$/.test(main.lastElementChild?.tagName || "")) throw new Error("daily_report_orphan_heading");
    for (const element of main.querySelectorAll("*")) {
      if (element.closest(".katex-mathml")) continue;
      const formula = element.closest(".math-node");
      if (formula && element !== formula) continue; // Formula visual width was checked before pagination.
      const mermaid = element.closest(".mermaid-figure");
      if (mermaid && element !== mermaid && element.tagName?.toLowerCase() !== "svg") continue;
      if (element.getBoundingClientRect().right > main.getBoundingClientRect().right + 1) throw new Error("daily_report_horizontal_overflow");
    }
  }
  const actualMath = [...root.querySelectorAll('.katex')].filter(n => !n.closest('[data-repeated]')).map(n => n.outerHTML);
  if (JSON.stringify(actualMath) !== JSON.stringify(originalMath)) throw new Error('math_integrity_mismatch');
  const mermaidBoxes = [];
  for (let pageIndex = 0; pageIndex < pages.length; pageIndex += 1) {
    const page = pages[pageIndex];
    const pageRect = page.getBoundingClientRect();
    for (const fig of page.querySelectorAll('.mermaid-figure[data-rendered="true"]')) {
      const figRect = fig.getBoundingClientRect();
      mermaidBoxes.push({
        page: pageIndex + 1,
        name: `page-${String(pageIndex + 1).padStart(3, "0")}.png`,
        x: Math.max(0, Math.floor(figRect.left - pageRect.left)),
        y: Math.max(0, Math.floor(figRect.top - pageRect.top)),
        width: Math.min(Math.round(pageRect.width), Math.ceil(figRect.width)),
        height: Math.min(Math.round(pageRect.height), Math.ceil(figRect.height)),
      });
    }
  }
  source.remove();
  headerTemplate.remove();
  return {
    math_preserved: true,
    math_count: originalMath.length,
    mermaid_count: mermaidBoxes.length,
    mermaid_boxes: mermaidBoxes,
    text_preserved: true,
    characters: original.length,
    page_count: pages.length,
    overflow_checked: true,
    orphan_headings_checked: true,
  };
}

async function renderDailyReport(browser, input, outputDir, maxPages) {
  const started = performance.now();
  const timings = {};
  const context = await browser.newContext({ viewport: { width: input.width, height: input.max_height }, deviceScaleFactor: 1, serviceWorkers: "block" });
  try {
    const page = await context.newPage();
    await page.route("**/*", route => route.abort());
    const html = input.math
      ? buildHtml(input).replace("</style>", require("./markdown.js").mathStyles() + "</style>")
      : buildHtml(input);
    await page.setContent(html, { waitUntil: "load" });
    await page.evaluate(markEmojiSequences, "body");
    await page.evaluate(() => document.fonts.ready);
    await page.evaluate(({ charts, resources }) => {
      const chartMap = new Map(charts.map((chart) => [chart.id, chart.html]));
      for (const slot of document.querySelectorAll(".chart-slot")) {
        const wrapper = document.createElement("div");
        wrapper.innerHTML = chartMap.get(slot.dataset.chartRef);
        const chart = wrapper.firstElementChild;
        const parent = slot.parentElement;
        if (parent?.tagName === "P" && parent.textContent.trim() === slot.textContent.trim() && parent.children.length === 1) parent.replaceWith(chart);
        else slot.replaceWith(chart);
      }
      const resourceMap = new Map(resources.map((item) => [item.ref, item]));
      for (const slot of document.querySelectorAll(".resource-slot")) {
        const item = resourceMap.get(slot.dataset.resourceRef);
        const figure = document.createElement("figure");
        figure.className = "resource-figure";
        const image = document.createElement("img");
        image.src = item.data;
        image.alt = slot.dataset.alt;
        figure.append(image);
        if (slot.dataset.alt) {
          const caption = document.createElement("figcaption");
          caption.textContent = slot.dataset.alt;
          figure.append(caption);
        }
        const parent = slot.parentElement;
        if (parent?.tagName === "P" && !parent.textContent.trim() && parent.children.length === 1) parent.replaceWith(figure);
        else slot.replaceWith(figure);
      }
    }, {
      charts: input.charts.map((chart) => ({ id: chart.id, html: chartHtml(chart) })),
      resources: input.resources.map((item) => ({ ...item, data: imageDataUri(item.path, item.mime) })),
    });
    await page.evaluate(async () => {
      await document.fonts.ready;
      await Promise.all([...document.images].map((image) => image.complete ? Promise.resolve() : new Promise((resolve, reject) => {
        image.addEventListener("load", resolve, { once: true });
        image.addEventListener("error", reject, { once: true });
      })));
    });
    if (input.math) {
      const md = require("./markdown.js");
      await md.renderMermaidDiagrams(page, input);
      await page.evaluate(markEmojiSequences, "#source");
      await page.evaluate(() => document.fonts.ready);
      await md.expandMarkdownWidth(page, input);
      await md.fitMermaidFigures(page, input);
      await md.validateFormulaGeometry(page, input);
    }
    timings.prepare_ms = performance.now() - started;
    const paginationStarted = performance.now();
    const evidence = await page.evaluate(paginationScript, {
      maxPages,
      pageHeight: input.page_height || input.max_height,
      maxHeight: input.max_height,
      minHeight: input.min_height,
    });
    timings.pagination_ms = performance.now() - paginationStarted;
    const captureStarted = performance.now();
    const pages = await capturePages(context, page, outputDir, { checkRegions: true });
    timings.capture_ms = performance.now() - captureStarted;
    timings.total_ms = performance.now() - started;
    evidence.capture_viewport_checked = true;
    evidence.timings_ms = Object.fromEntries(Object.entries(timings).map(([name, ms]) => [name.replace(/_ms$/, ""), Math.round(ms)]));
    return { pages, evidence };
  } finally {
    await context.close();
  }
}

async function capturePages(context, page, outputDir, { checkRegions = false } = {}) {
  // A document-coordinate clip after scrollTo can land partly outside the
  // compositor's viewport even when the DOM reports the new scroll position.
  // Keep the screenshot surface page-sized, but lay out only the selected
  // article at the origin. This makes every capture independent of scrolling.
  const articles = page.locator("#pages > .page");
  const dimensions = await articles.evaluateAll(nodes => nodes.map(node => {
    const { width, height } = node.getBoundingClientRect();
    return { width, height };
  }));
  const client = await context.newCDPSession(page);
  let isolation;
  try {
    isolation = await page.addStyleTag({ content: `
      #pages > .page:not([data-capture-page]) { display: none; }
      #pages > .page[data-capture-page] { margin-top: 0; }
    ` });
    const pages = [];
    for (let index = 0; index < dimensions.length; index += 1) {
      const name = `page-${String(index + 1).padStart(3, "0")}.png`;
      const clip = await articles.nth(index).evaluate((article, { expected, checkRegions }) => {
        const root = article.parentElement;
        root.querySelector("[data-capture-page]")?.removeAttribute("data-capture-page");
        article.setAttribute("data-capture-page", "");
        const rect = article.getBoundingClientRect();
        const { width, height, x, y } = rect;
        const viewport = window.visualViewport;
        if (x !== 0 || y !== 0 || viewport.pageLeft !== 0 || viewport.pageTop !== 0
            || width !== expected.width || height !== expected.height
            || width <= 0 || height <= 0 || width > viewport.width || height > viewport.height) {
          throw new Error("render_page_outside_capture_viewport");
        }
        if (checkRegions) {
          for (const region of article.children) {
            const box = region.getBoundingClientRect();
            if (box.left < 0 || box.top < 0 || box.right > width || box.bottom > height) {
              throw new Error("render_page_region_outside_capture");
            }
          }
        }
        return { x, y, width, height, scale: 1 };
      }, { expected: dimensions[index], checkRegions });
      const { data } = await client.send("Page.captureScreenshot", {
        format: "png", fromSurface: true, captureBeyondViewport: false, clip,
      });
      fs.writeFileSync(path.join(outputDir, name), Buffer.from(data, "base64"));
      pages.push({ name, width: Math.round(clip.width), height: Math.round(clip.height) });
    }
    return pages;
  } finally {
    await client.detach();
    if (isolation) await isolation.evaluate(style => {
      document.querySelector("#pages > .page[data-capture-page]")?.removeAttribute("data-capture-page");
      style.remove();
    });
  }
}

module.exports = { buildHtml, chartHtml, paginationScript, renderDailyReport, capturePages };
