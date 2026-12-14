"use strict";
const fs = require("node:fs");

// Cover emoji sequences without claiming ASCII, CJK punctuation or math arrows.
const range = "U+200D,U+20E3,U+231A-231B,U+23E9-23FA,U+25AA-25AB,U+25B6,U+25C0,U+25FB-25FE,U+2600-27BF,U+2934-2935,U+2B05-2B07,U+2B1B-2B1C,U+2B50,U+2B55,U+FE0F,U+1F000-1FAFF,U+E0020-E007F";
const systems = ['Apple Color Emoji', 'Segoe UI Emoji', 'Noto Color Emoji'];
const font = (value, fallback) => /^[\p{L}\p{N} ._-]{1,80}$/u.test(value || "") ? value : fallback;
const quote = value => JSON.stringify(value);
const emoji = ["Azimuth Emoji", "Azimuth System Emoji"].map(quote).join(", ");
const sans = [
  font(process.env.RENDER_SERVICE_SANS_FONT, "Arial"),
  font(process.env.RENDER_SERVICE_CJK_FONT, "Noto Sans CJK SC"),
  "Noto Sans CJK", "PingFang SC", "Microsoft YaHei", "DejaVu Sans",
].map(quote).join(", ");
const mono = [
  font(process.env.RENDER_SERVICE_MONO_FONT, "Consolas"),
  "Menlo", "Liberation Mono", "Noto Sans Mono CJK SC", "Noto Sans CJK SC",
  "PingFang SC", "Microsoft YaHei", "DejaVu Sans Mono",
].map(quote).join(", ");
const sansFamily = `${emoji}, ${sans}, sans-serif`;
const monoFamily = `${emoji}, ${mono}, monospace`;

const styles = new Map();
function fontStyles(file = process.env.RENDER_SERVICE_EMOJI_FONT) {
  const key = file || "";
  if (styles.has(key)) return styles.get(key);
  const faces = [];
  if (file) {
    const bytes = fs.readFileSync(file);
    const format = bytes.subarray(0, 4).toString() === 'wOF2' ? 'woff2' : 'truetype';
    faces.push(["Azimuth Emoji", `url(data:font/${format};base64,${bytes.toString("base64")}) format("${format}")`,
      "size-adjust: 94%; ascent-override: 94%; descent-override: 23%;"]);
  }
  faces.push(["Azimuth System Emoji", systems.map(name => `local(${quote(name)})`).join(", "), ""]);
  const css = faces.map(([name, source, metrics]) =>
    `@font-face { font-family: "${name}"; src: ${source}; unicode-range: ${range}; ${metrics} }`).join("\n");
  const sequenceCSS = faces.map(([name, source, metrics]) =>
    `@font-face { font-family: "${name} Sequence"; src: ${source}; unicode-range: U+23,U+2A,U+30-39,U+2194-2199,U+21A9-21AA,${range}; ${metrics} }`).join("\n") +
    ` .azimuth-emoji-sequence { font-family: "Azimuth Emoji Sequence", "Azimuth System Emoji Sequence", ${emoji}; }`;
  styles.set(key, css + sequenceCSS);
  return css + sequenceCSS;
}

// A keycap and an ordinary digit share a base code point. Let only complete
// keycaps and VS16-qualified arrows see the wider face. Keep the same Unicode
// in the DOM, including all selectors, joins, and surrounding code whitespace.
function markEmojiSequences(selector) {
  const root = document.querySelector(selector);
  if (!root) return;
  const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
  const pattern = /[#*0-9]\uFE0F?\u20E3|[\u2194-\u2199\u21A9\u21AA]\uFE0F/gu;
  const nodes = [];
  let node;
  while ((node = walker.nextNode())) {
    if (!node.parentElement.closest(".katex, script, style, .azimuth-emoji-sequence") &&
        (node.parentElement.namespaceURI === "http://www.w3.org/1999/xhtml" ||
         node.parentElement.closest("text")?.namespaceURI === "http://www.w3.org/2000/svg")) {
      nodes.push(node);
    }
  }
  for (const text of nodes) {
    const matches = [...text.data.matchAll(pattern)];
    if (!matches.length) continue;
    const fragment = document.createDocumentFragment();
    let start = 0;
    for (const match of matches) {
      fragment.append(text.data.slice(start, match.index));
      const svg = text.parentElement.namespaceURI === "http://www.w3.org/2000/svg";
      const span = svg ? document.createElementNS("http://www.w3.org/2000/svg", "tspan") : document.createElement("span");
      span.setAttribute("class", "azimuth-emoji-sequence");
      span.textContent = match[0];
      fragment.append(span);
      start = match.index + match[0].length;
    }
    fragment.append(text.data.slice(start));
    text.replaceWith(fragment);
  }
}

module.exports = { fontStyles, sansFamily, monoFamily, markEmojiSequences };
