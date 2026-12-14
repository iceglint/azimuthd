"use strict";

// KaTeX supports known Unicode scripts and enclosed/CJK symbols through
// text-mode fallback. Strict compatibility warnings must not reject labels.
function strict(errorCode) {
  return errorCode === "unicodeTextInMathMode" || errorCode === "unknownSymbol" || errorCode === "symbolNotInFont"
    ? "ignore" : "error";
}

function renderOptions(displayMode) {
  return { displayMode, throwOnError: true, strict, trust: false,
    maxExpand: 1000, output: "htmlAndMathml" };
}

module.exports = { strict, renderOptions };
