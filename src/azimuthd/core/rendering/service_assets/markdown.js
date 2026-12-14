"use strict";

const fs = require("fs");
const path = require("path");
const MarkdownIt = require("markdown-it");
const katex = require("katex");
const texmath = require("markdown-it-texmath");
const { sansFamily } = require("./fonts.js");

class MarkdownError extends Error {
  constructor(code, details) {
    super(details.message);
    this.code = code;
    this.details = details;
  }
}

function escapeHtml(text) {
  return String(text).replaceAll("&", "&amp;").replaceAll('"', "&quot;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
}

let stylesheet;
function mathStyles() {
  if (stylesheet === undefined) {
    const root = path.dirname(require.resolve("katex/dist/katex.min.css"));
    stylesheet = fs.readFileSync(path.join(root, "katex.min.css"), "utf8")
      .replace(/url\(fonts\/([^)]+)\)/g, (_match, name) =>
        `url(data:font/${path.extname(name).slice(1)};base64,${fs.readFileSync(path.join(root, "fonts", name)).toString("base64")})`);
  }
  return stylesheet + `\n.math-inline, .katex { display:inline-block; white-space:nowrap; }
    .katex { font-size:1.12em; } .math-block { display:block; margin:0 0 20px; }
    .equation-number { display:block; text-align:right; font-size:20px; }
    .katex-display { margin:22px 0; }
    table { table-layout: auto; }
    .page { padding: 34px 52px 26px; }
    .page-head { padding-bottom: 10px; margin-bottom: 14px; }
    .page-foot { flex: 0 0 38px; padding-top: 8px; }
    .resource-figure img { max-height: 580px; }
    .mermaid-figure { break-inside: avoid; border: 1px solid #c5d7d4; background: rgba(255,255,255,.72); padding: 16px 20px; margin: 0 auto 18px; text-align: center; overflow: hidden; font-size: 16px; line-height: 1.35; }
    .mermaid-figure svg { display: block; max-width: 100%; height: auto !important; margin: 0 auto; }
    .mermaid-figure p, .mermaid-figure span, .mermaid-figure div, [id^="dm"] p, [id^="dm"] span, [id^="dm"] div { margin: 0; overflow-wrap: normal; word-break: normal; line-height: 1.35; }`;
}

let mermaidScriptPath;
function getMermaidScriptPath() {
  if (mermaidScriptPath === undefined) {
    mermaidScriptPath = require.resolve("mermaid/dist/mermaid.min.js");
  }
  return mermaidScriptPath;
}

function katexOptions(displayMode) {
  return {
    displayMode,
    throwOnError: true,
    strict: (errorCode) => (errorCode === "unicodeTextInMathMode" ? "ignore" : "error"),
    output: "htmlAndMathml",
  };
}

function pickPipeSentinel(source) {
  for (let code = 0xe000; code <= 0xf8ff; code += 1) {
    const ch = String.fromCharCode(code);
    if (!source.includes(ch)) return ch;
  }
  return null;
}

function protectTableMathPipes(markdown) {
  if (!markdown.includes("|") || !markdown.includes("$")) return { source: markdown, sentinel: null };
  const sentinel = pickPipeSentinel(markdown);
  if (!sentinel) return { source: markdown, sentinel: null };
  let fence = null;
  let changed = false;
  const lines = markdown.split("\n").map((line) => {
    const fenceMatch = /^ {0,3}(`{3,}|~{3,})(.*)$/.exec(line);
    if (fence) {
      if (fenceMatch && fenceMatch[1][0] === fence[0] && fenceMatch[1].length >= fence.length && !fenceMatch[2].trim()) {
        fence = null;
      }
      return line;
    }
    if (fenceMatch && (fenceMatch[1][0] !== "`" || !fenceMatch[2].includes("`"))) {
      fence = fenceMatch[1];
      return line;
    }
    if (!line.includes("|") || !line.includes("$") || /^(?: {4}|\t)/.test(line)) return line;
    let out = "";
    let pos = 0;
    while (pos < line.length) {
      if (line[pos] === "`") {
        let ticks = 1;
        while (line[pos + ticks] === "`") ticks += 1;
        const marker = "`".repeat(ticks);
        let search = pos + ticks;
        let found = -1;
        while (search < line.length) {
          const idx = line.indexOf(marker, search);
          if (idx === -1) break;
          if (line[idx - 1] !== "`" && line[idx + ticks] !== "`") {
            found = idx;
            break;
          }
          search = idx + 1;
        }
        if (found !== -1) {
          out += line.slice(pos, found + ticks);
          pos = found + ticks;
          continue;
        }
        out += marker;
        pos += ticks;
        continue;
      }
      if (line[pos] === "\\" && pos + 1 < line.length && (line[pos + 1] === "$" || line[pos + 1] === "\\")) {
        out += line.slice(pos, pos + 2);
        pos += 2;
        continue;
      }
      if (line[pos] === "$") {
        let matched = false;
        for (const rule of texmath.rules.dollars.inline) {
          if (rule.pre && !rule.pre(line, pos)) continue;
          rule.rex.lastIndex = pos;
          const match = rule.rex.exec(line);
          if (!match) continue;
          const endPos = rule.rex.lastIndex - 1;
          if (rule.post && !rule.post(line, endPos)) continue;
          const rawSpan = match[0];
          const content = match[1];
          if (content.includes("|")) {
            let valid = true;
            try {
              katex.renderToString(content, katexOptions(!!rule.displayMode));
            } catch (_) {
              valid = false;
            }
            if (valid) {
              out += rawSpan.replaceAll("|", sentinel);
              changed = true;
              pos = rule.rex.lastIndex;
              matched = true;
              break;
            }
          }
          out += rawSpan;
          pos = rule.rex.lastIndex;
          matched = true;
          break;
        }
        if (matched) continue;
      }
      out += line[pos];
      pos += 1;
    }
    return out;
  });
  return changed ? { source: lines.join("\n"), sentinel } : { source: markdown, sentinel: null };
}

function prepareMarkdown(input) {
  const md = new MarkdownIt({ html: false, breaks: true }).use(texmath, { engine: katex, delimiters: "dollars" });
  const { source, sentinel } = protectTableMathPipes(input.markdown);
  if (sentinel) {
    md.core.ruler.before("inline", "restore_table_math_pipes", (state) => {
      for (const token of state.tokens) {
        if (token.content && token.content.includes(sentinel)) {
          token.content = token.content.replaceAll(sentinel, "|");
        }
      }
    });
  }
  for (const rule of texmath.rules.dollars.inline) {
    const parse = texmath.inline(rule);
    md.inline.ruler.at(rule.name, (state, silent) => {
      const start = state.pos;
      const count = state.tokens.length;
      const result = parse(state, silent);
      if (result && !silent && state.tokens.length > count) state.tokens.at(-1).meta = { offset: start };
      return result;
    });
  }
  // A block parser consumes whole source lines. Leave same-line trailing
  // prose to the inline parser instead of silently discarding it.
  for (const rule of texmath.rules.dollars.block) {
    const parse = texmath.block(rule);
    md.block.ruler.at(rule.name, (state, begin, end, silent) => {
      rule.rex.lastIndex = state.bMarks[begin] + state.tShift[begin];
      const match = rule.rex.exec(state.src);
      if (!match || state.src.slice(rule.rex.lastIndex).split("\n")[0].trim()) return false;
      return parse(state, begin, end, silent);
    });
  }
  const formulas = [];
  md.core.ruler.after("inline", "formula_locations", (state) => {
    let line = 1;
    for (const token of state.tokens) {
      if (token.map) line = token.map[0] + 1;
      for (const math of token.type === "inline" ? token.children : [token]) {
        if (!math.type.startsWith("math_")) continue;
        const location = math.map ? math.map[0] + 1 : line + token.content.slice(0, math.meta?.offset || 0).split("\n").length - 1;
        math.meta = { index: formulas.length + 1, line: location, latex: math.content };
        formulas.push(math.meta);
      }
    }
  });
  for (const rule of [...texmath.rules.dollars.inline, ...texmath.rules.dollars.block]) {
    md.renderer.rules[rule.name] = (tokens, index) => {
      const token = tokens[index];
      const display = token.block || !!rule.displayMode;
      let rendered;
      try {
        rendered = katex.renderToString(token.content, katexOptions(display));
      } catch (error) {
        throw new MarkdownError("formula_invalid", { formula: token.meta, message: String(error.message), suggestion: "Correct this formula's LaTeX and resubmit the complete Markdown." });
      }
      const tag = token.block ? "div" : "span";
      const number = token.type === "math_block_eqno" ? `<span class="equation-number">(${escapeHtml(token.info)})</span>` : "";
      return `<${tag} class="math-node ${display ? "math-block" : "math-inline"}" data-formula-index="${token.meta.index}">${rendered}${number}</${tag}>`;
    };
  }
  const used = new Set();
  const resources = new Set(input.resources.map(item => item.ref));
  const defaultFence = md.renderer.rules.fence || ((tokens, idx, options, env, self) => self.renderToken(tokens, idx, options));
  md.renderer.rules.fence = (tokens, index, options, env, self) => {
    const token = tokens[index];
    const info = (token.info || "").trim().split(/\s+/)[0].toLowerCase();
    if (info === "mermaid") {
      return `<figure class="mermaid-figure" data-mermaid-source="${escapeHtml(token.content)}"><pre><code class="language-mermaid">${escapeHtml(token.content)}</code></pre></figure>\n`;
    }
    return defaultFence(tokens, index, options, env, self);
  };
  md.renderer.rules.image = (tokens, index) => {
    const token = tokens[index];
    const src = token.attrGet("src") || "";
    const ref = src.slice(9);
    if (!src.startsWith("resource:")) throw new MarkdownError("unsupported_image_reference", { message: "Use an uploaded resource:<ref> image reference." });
    if (!resources.has(ref) || used.has(ref)) throw new MarkdownError("invalid_resource_reference", { message: `Unknown or repeated image resource: ${ref}` });
    used.add(ref);
    return `<span class="resource-slot" data-resource-ref="${escapeHtml(ref)}" data-alt="${escapeHtml(token.content)}"></span>`;
  };
  const html = md.render(source);
  if (used.size !== resources.size) throw new MarkdownError("unused_resource", { message: "Every uploaded resource must be referenced exactly once." });
  return { html, formulas, math: true };
}

async function renderMermaidDiagrams(page) {
  const hasMermaid = await page.evaluate(() => Boolean(document.querySelector("#source .mermaid-figure")));
  if (!hasMermaid) return;
  await page.addScriptTag({ path: getMermaidScriptPath() });
  await page.evaluate(async fontFamily => {
    const mermaid = globalThis.mermaid;
    mermaid.initialize({
      startOnLoad: false,
      securityLevel: "strict",
      theme: "default",
      fontFamily,
      flowchart: { htmlLabels: true, curve: "basis", wrappingWidth: 320, padding: 14 },
      sequence: { useMaxWidth: true },
      gantt: { useMaxWidth: true },
    });
    const figures = [...document.querySelectorAll("#source .mermaid-figure")];
    let index = 0;
    for (const figure of figures) {
      index += 1;
      const rawSource = (figure.getAttribute("data-mermaid-source") || "").trim();
      if (!rawSource) {
        const fallback = figure.querySelector("pre");
        if (fallback) figure.replaceWith(fallback);
        continue;
      }
      const normalized = rawSource.replace(/\\n/g, "<br/>");
      const candidates = normalized !== rawSource ? [normalized, rawSource] : [rawSource];
      let renderedSvg = null;
      for (let attempt = 0; attempt < candidates.length; attempt += 1) {
        const candidate = candidates[attempt];
        const renderId = `mermaid-svg-${index}-${attempt}`;
        try {
          await mermaid.parse(candidate);
          const { svg } = await mermaid.render(renderId, candidate);
          renderedSvg = svg;
          break;
        } catch (_) {
          const stray = document.getElementById(`d${renderId}`) || document.getElementById(renderId);
          if (stray) stray.remove();
        }
      }
      for (const stray of document.querySelectorAll('[id^="dmermaid-svg-"]')) {
        stray.remove();
      }
      if (renderedSvg) {
        figure.innerHTML = renderedSvg;
        figure.dataset.rendered = "true";
      } else {
        const fallback = figure.querySelector("pre");
        if (fallback) figure.replaceWith(fallback);
      }
    }
  }, sansFamily);
}

async function expandMarkdownWidth(page, input) {
  const maxWidth = input.max_width || input.width;
  if (!maxWidth || maxWidth <= input.width) return;
  let currentWidth = input.width;
  for (let attempt = 0; attempt < 6 && currentWidth < maxWidth; attempt += 1) {
    const extra = await page.evaluate(() => {
      const source = document.querySelector("#source");
      let needed = Math.max(0, source.scrollWidth - source.clientWidth);
      for (const node of source.querySelectorAll(".math-node")) {
        const visual = node.querySelector(".katex-html");
        const boxes = [...visual.children].map((el) => el.getBoundingClientRect()).filter((box) => box.width > 0);
        if (!boxes.length) continue;
        const visualWidth = Math.max(...boxes.map((box) => box.right)) - Math.min(...boxes.map((box) => box.left));
        let container = node.parentElement;
        while (container !== source && ["inline", "contents"].includes(getComputedStyle(container).display)) {
          container = container.parentElement;
        }
        const parentStyle = getComputedStyle(container);
        const parentWidth = Math.min(
          source.clientWidth,
          container.clientWidth - parseFloat(parentStyle.paddingLeft) - parseFloat(parentStyle.paddingRight),
        );
        needed = Math.max(needed, visualWidth - parentWidth);
      }
      for (const svg of source.querySelectorAll('.mermaid-figure[data-rendered="true"] svg')) {
        const vb = svg.viewBox && svg.viewBox.baseVal;
        const intrinsicWidth = (vb && vb.width > 0) ? vb.width : parseFloat(svg.getAttribute("width")) || 0;
        if (intrinsicWidth <= 0) continue;
        const figure = svg.closest(".mermaid-figure");
        const figStyle = getComputedStyle(figure);
        const padX = parseFloat(figStyle.paddingLeft) + parseFloat(figStyle.paddingRight) +
          parseFloat(figStyle.borderLeftWidth) + parseFloat(figStyle.borderRightWidth);
        needed = Math.max(needed, intrinsicWidth + padX - source.clientWidth);
      }
      return needed;
    });
    if (extra <= 0.5) break;
    const nextWidth = Math.min(maxWidth, Math.ceil(currentWidth + extra + 2));
    if (nextWidth <= currentWidth) break;
    currentWidth = nextWidth;
    await page.setViewportSize({ width: currentWidth, height: input.max_height });
    await page.evaluate((width) => {
      document.querySelector("#source").style.width = `${width - 104}px`;
      document.querySelector("#pages").style.width = `${width}px`;
      let style = document.querySelector("#dynamic-page-width");
      if (!style) {
        style = document.createElement("style");
        style.id = "dynamic-page-width";
        document.head.append(style);
      }
      style.textContent = `.page { width: ${width}px; }`;
    }, currentWidth);
  }
  input.width = currentWidth;
}

async function fitMermaidFigures(page, input) {
  await page.evaluate(({ maxHeight }) => {
    const source = document.querySelector("#source");
    const figures = [...source.querySelectorAll('.mermaid-figure[data-rendered="true"]')];
    if (!figures.length) return;
    const probe = document.createElement("article");
    probe.className = "page";
    probe.style.height = `${maxHeight}px`;
    const head = document.querySelector("#header-template").cloneNode(true);
    head.removeAttribute("id");
    head.className = "page-head";
    const main = document.createElement("main");
    main.className = "content";
    const foot = document.createElement("footer");
    foot.className = "page-foot";
    probe.append(head, main, foot);
    document.body.append(probe);
    const availableHeight = main.clientHeight;
    const availableWidth = main.clientWidth;
    probe.remove();

    for (const figure of figures) {
      const svg = figure.querySelector("svg");
      if (!svg) continue;
      let headingsHeight = 0;
      for (let prev = figure.previousElementSibling; prev && /^H[1-6]$/.test(prev.tagName); prev = prev.previousElementSibling) {
        const st = getComputedStyle(prev);
        headingsHeight += prev.getBoundingClientRect().height + parseFloat(st.marginTop) + parseFloat(st.marginBottom);
      }
      const figStyle = getComputedStyle(figure);
      const padX = parseFloat(figStyle.paddingLeft) + parseFloat(figStyle.paddingRight) +
        parseFloat(figStyle.borderLeftWidth) + parseFloat(figStyle.borderRightWidth);
      const chromeY = parseFloat(figStyle.paddingTop) + parseFloat(figStyle.paddingBottom) +
        parseFloat(figStyle.borderTopWidth) + parseFloat(figStyle.borderBottomWidth) +
        parseFloat(figStyle.marginTop) + parseFloat(figStyle.marginBottom);
      const maxSvgHeight = Math.max(120, availableHeight - headingsHeight - chromeY - 8);
      const vb = svg.viewBox && svg.viewBox.baseVal;
      const intrinsicWidth = (vb && vb.width > 0) ? vb.width : svg.getBoundingClientRect().width;
      const svgBox = svg.getBoundingClientRect();
      let targetSvgWidth = Math.min(availableWidth - padX, intrinsicWidth || svgBox.width);
      if (svgBox.height > maxSvgHeight && svgBox.height > 0) {
        const scale = maxSvgHeight / svgBox.height;
        targetSvgWidth = Math.max(80, Math.min(targetSvgWidth, Math.floor(svgBox.width * scale)));
        svg.style.maxWidth = `${targetSvgWidth}px`;
      }
      if (targetSvgWidth > 0) {
        figure.style.width = `${Math.min(availableWidth, Math.ceil(targetSvgWidth + padX + 2))}px`;
      }
    }
  }, { maxHeight: input.max_height });
}

async function validateFormulaGeometry(page, input) {
  const issue = await page.evaluate(({ formulas, maxHeight }) => {
    const source = document.querySelector("#source");
    const probe = document.createElement("article");
    probe.className = "page";
    probe.style.height = `${maxHeight}px`;
    const head = document.querySelector("#header-template").cloneNode(true);
    head.removeAttribute("id"); head.className = "page-head";
    const main = document.createElement("main"); main.className = "content";
    const foot = document.createElement("footer"); foot.className = "page-foot";
    probe.append(head, main, foot); document.body.append(probe);
    const maxWidth = main.clientWidth, availableHeight = main.clientHeight;
    probe.remove();
    for (const node of source.querySelectorAll(".math-node")) {
      const visual = node.querySelector(".katex-html");
      // KaTeX uses deliberately oversized, clipped SVGs for radicals. Measure
      // its top-level visual boxes, not hidden/clipped implementation geometry.
      const boxes = [...visual.children].map(el => el.getBoundingClientRect()).filter(box => box.width > 0);
      const visualWidth = Math.max(...boxes.map(box => box.right)) - Math.min(...boxes.map(box => box.left));
      // Inline formatting elements (strong/em/a/span) have clientWidth=0.
      // Measure the containing layout box, not an inline text wrapper. Retain
      // table-cell and other real box constraints, and the page width ceiling.
      let container = node.parentElement;
      while (container !== source && ["inline", "contents"].includes(getComputedStyle(container).display)) {
        container = container.parentElement;
      }
      const parentStyle = getComputedStyle(container);
      const parentWidth = Math.min(maxWidth, container.clientWidth - parseFloat(parentStyle.paddingLeft) - parseFloat(parentStyle.paddingRight));
      const nodeStyle = getComputedStyle(node);
      const height = node.getBoundingClientRect().height + parseFloat(nodeStyle.marginTop) + parseFloat(nodeStyle.marginBottom);
      const formula = formulas[Number(node.dataset.formulaIndex) - 1];
      if (visualWidth > parentWidth + 1) return { code: "formula_too_wide", formula, measured_width: Math.ceil(visualWidth), available_width: Math.floor(parentWidth) };
      if (height > availableHeight + 1) return { code: "formula_too_tall", formula, measured_height: Math.ceil(height), available_height: Math.floor(availableHeight) };
    }
    return null;
  }, { formulas: input.formulas, maxHeight: input.max_height });
  if (issue) {
    const { code, ...details } = issue;
    throw new MarkdownError(code, { ...details, message: `Formula ${issue.formula.index} at Markdown line ${issue.formula.line} does not fit the page.`, suggestion: "Split the formula into aligned lines or smaller blocks without changing its mathematical meaning, then resubmit the complete Markdown." });
  }
}

module.exports = { prepareMarkdown, mathStyles, renderMermaidDiagrams, expandMarkdownWidth, fitMermaidFigures, validateFormulaGeometry, MarkdownError };
