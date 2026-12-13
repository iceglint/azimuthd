"use strict";

// Runs in the browser. Keep one DOM layout; capture contiguous, bounded strips
// without cutting a visible prose line or a whole mathematical object.
function capturePlan(element, maxPixels) {
  const box = element.getBoundingClientRect();
  const x = Math.floor(box.left), width = Math.ceil(box.right) - x;
  const top = Math.floor(box.top), bottom = Math.ceil(box.bottom);
  const maxHeight = Math.min(1000, Math.floor(maxPixels / (width * 4))); // deviceScaleFactor=2
  if (maxHeight < 1) return { error: "formula_image_pixel_budget" };
  if (bottom - top <= maxHeight) return [{ x, y: top, width, height: bottom - top }];

  const occupied = [];
  const protect = rect => {
    if (rect.width && rect.height) {
      occupied.push([rect.top, rect.bottom]);
    }
  };
  const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
  let node;
  while ((node = walker.nextNode())) {
    if (node.parentElement.closest(".math-node") || !node.textContent.trim()) continue;
    const range = document.createRange();
    range.selectNodeContents(node);
    for (const rect of range.getClientRects()) protect(rect);
  }
  for (const math of element.querySelectorAll(".math-node")) {
    const rects = [math.getBoundingClientRect(),
      ...[...math.querySelector(".katex-html").children].map(n => n.getBoundingClientRect())];
    const visible = rects.filter(r => r.width && r.height);
    if (visible.length) occupied.push([
      Math.min(...visible.map(r => r.top)), Math.max(...visible.map(r => r.bottom))]);
  }
  occupied.sort((a, b) => a[0] - b[0]);
  const intervals = [];
  for (const [a, b] of occupied) {
    const last = intervals.at(-1);
    if (last && a < last[1]) last[1] = Math.max(last[1], b);
    else intervals.push([a, b]);
  }
  const safe = y => !intervals.some(([a, b]) => a < y && y < b);
  const rowEnds = [...element.querySelectorAll("tr")]
    .map(row => Math.ceil(row.getBoundingClientRect().bottom)).filter(safe);
  const captures = [];
  for (let y = top; y < bottom;) {
    let end = Math.min(bottom, y + maxHeight);
    if (end < bottom) {
      let crossing;
      while ((crossing = intervals.find(([a, b]) => a < end && end < b))) {
        end = Math.floor(crossing[0]);
      }
      const rowEnd = rowEnds.filter(value => value > y && value <= end).at(-1);
      if (rowEnd !== undefined) end = rowEnd;
    }
    if (end <= y) return { error: "formula_image_pixel_budget" };
    captures.push({ x, y, width, height: end - y });
    y = end;
  }
  return captures;
}

module.exports = { capturePlan };
