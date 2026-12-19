"""Jump from source structure or grouped matches to exact source lines."""
import argparse
import ast
import base64
from dataclasses import asdict, dataclass
import difflib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import tokenize

from azimuthd.tools.inspection.compact_output import add_output, emit, error, nonnegative


@dataclass
class Symbol:
    name: str
    kind: str
    signature: str
    start: int
    end: int
    depth: int = 0
    decorators: tuple = ()
    approximate: bool = False


BLOCK_KINDS = {"class", "struct", "namespace", "method", "function", "func",
               "generator", "section", "interface", "trait", "impl", "module"}


def source_lines(source):
    # AST and ctags count physical newline characters, not, e.g., a U+2028
    # within a string literal (which str.splitlines() would treat as a line).
    return source.removesuffix("\n").split("\n") if source else []


def python_symbols(source):
    result = []

    def walk(body, parents=()):
        for node in body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                decor = tuple("@" + ast.unparse(d) for d in node.decorator_list)
                name = ".".join((*parents, node.name))
                if isinstance(node, ast.ClassDef):
                    bases = ", ".join(ast.unparse(arg) for arg in [*node.bases, *node.keywords])
                    sig = node.name + (f"({bases})" if bases else "")
                    kind = "class"
                else:
                    args = ast.unparse(node.args)
                    sig = f"{node.name}({args})"
                    if node.returns:
                        sig += f" -> {ast.unparse(node.returns)}"
                    kind = "async def" if isinstance(node, ast.AsyncFunctionDef) else "def"
                result.append(Symbol(name, kind, sig,
                                     min([node.lineno, *(d.lineno for d in node.decorator_list)]),
                                     node.end_lineno, len(parents), decor))
                walk(node.body, (*parents, node.name))
            elif not parents and isinstance(node, (ast.Assign, ast.AnnAssign, ast.TypeAlias)):
                targets = node.targets if isinstance(node, ast.Assign) else [
                    node.name if isinstance(node, ast.TypeAlias) else node.target]
                for target in targets:
                    for item in ast.walk(target):
                        if isinstance(item, ast.Name) and isinstance(item.ctx, ast.Store):
                            sig = item.id
                            if isinstance(node, ast.AnnAssign):
                                sig += ": " + ast.unparse(node.annotation)
                            result.append(Symbol(item.id, "binding", sig, node.lineno, node.end_lineno))

    walk(ast.parse(source).body)
    return result


def fallback(path, lines):
    headings, blocks = [], []
    markdown = path.suffix.lower() in (".md", ".markdown", ".mdx")
    fence = None
    for i, line in enumerate(lines, 1):
        if markdown:
            marker = re.match(r"^ {0,3}(`{3,}|~{3,})", line)
            if marker:
                token = marker[1]
                if fence is None:
                    fence = token
                elif token.startswith(fence) and not line[marker.end():].strip():
                    fence = None
            elif fence is None and (heading := re.match(r"^ {0,3}(#{1,6})\s+(.+?)\s*#*\s*$", line)):
                headings.append((i, len(heading[1]), heading[2]))
            continue
        decl = re.match(r"^\s*((?:(?:export|pub|async)\s+)*(?:class|struct|enum|interface|"
                        r"fn|func|function|def))\s+([^\W\d]\w*)\b", line)
        if not decl:
            decl = re.match(r"^\s*([\w:~*&<>]+(?:\s+[\w:~*&<>]+)*)\s+([\w:~]+)"
                            r"\s*\([^;]*\)\s*\{", line)
        if not decl and (shell := re.match(r"^\s*(?:function\s+)?([\w-]+)\s*\(\s*\)\s*\{", line)):
            blocks.append((i, "function", shell[1], line.strip()))
        if decl:
            blocks.append((i, decl[1], decl[2], line.strip()))
    for k, (i, level, name) in enumerate(headings):
        end = next((j - 1 for j, lev, _ in headings[k + 1:] if lev <= level), len(lines))
        yield Symbol(name, "heading", name, i, end, level - 1)
    for k, (i, kind, name, sig) in enumerate(blocks):
        end = blocks[k + 1][0] - 1 if k + 1 < len(blocks) else len(lines)
        yield Symbol(name, kind, sig, i, end, approximate=True)


def load(path):
    if path.suffix.lower() in (".py", ".pyi", ".pyw"):
        with tokenize.open(path) as handle:
            source = handle.read()
        try:
            return source_lines(source), python_symbols(source), "ast"
        except (SyntaxError, ValueError):
            pass
    else:
        source = path.read_text(encoding="utf-8", errors="replace")

    lines = source_lines(source)
    tags = []
    try:
        proc = subprocess.run(
            ["ctags", "--options=NONE", "--output-format=json", "--fields=+neS", "-o", "-",
             str(path.resolve())], capture_output=True, check=True)
        tags = [item for line in proc.stdout.splitlines() if
                (item := json.loads(line)).get("_type") == "tag" and "line" in item]
    except (OSError, subprocess.CalledProcessError, ValueError):
        pass
    if not tags:
        return lines, sorted(fallback(path, lines), key=lambda s: s.start), "fallback"
    result = []
    tags.sort(key=lambda item: item["line"])
    for item in tags:
        start = item["line"]
        scope = item.get("scope")
        name = (scope.replace("::", ".") + "." if scope else "") + item["name"]
        kind = item["kind"]
        sig = item["name"] + (item.get("signature") or "")
        end = item.get("end")
        depth = name.count(".")
        result.append(Symbol(name, kind, sig, start, end or start, depth,
                             approximate=end is None and kind in BLOCK_KINDS))
    # Older language parsers can recognize scope but omit end. Use the next
    # peer/enclosing boundary as an upper estimate rather than a one-line body.
    for i, symbol in enumerate(result):
        if symbol.approximate:
            peer = next((s.start - 1 for s in result[i+1:]
                         if s.start > symbol.start and s.depth <= symbol.depth
                         and s.kind in BLOCK_KINDS), len(lines))
            parent = min((s.end for s in result[:i] if not s.approximate
                          and s.depth < symbol.depth and s.start <= symbol.start <= s.end),
                         default=len(lines))
            symbol.end = max(symbol.start, min(peer, parent))
    return lines, sorted(result, key=lambda s: (s.start, s.depth)), "ctags"


def show_symbol(item):
    details = " ".join(item["decorators"])
    if len(details) > 140:
        details = details[:139] + "…"
    return (f"{'  ' * item['depth']}{item['kind']} {item['signature']} "
            f"({'≈' if item['approximate'] else ''}L{item['start']}-L{item['end']})"
            + (f" {details}" if details else ""))


def sym(args, lines, symbols):
    matches = [s for s in symbols if args.symbol == s.name]
    if not matches:
        matches = [s for s in symbols if args.symbol == s.name.rsplit(".", 1)[-1]]
    if not matches:
        names = list(dict.fromkeys(s.name for s in symbols))
        close = [s for s in names if args.symbol.casefold() in s.casefold()]
        if not close:
            ranking = sorted(names, key=lambda s: difflib.SequenceMatcher(
                None, args.symbol.casefold(), s.casefold()).ratio(), reverse=True)
            close = ranking[:8]
        emit(close[:8], args, header=f"No exact symbol {args.symbol!r}. Candidates:")
        return
    if len({s.name for s in matches}) > 1:
        emit([asdict(s) for s in matches], args, header="Ambiguous symbol; use a qualified name.",
             render=lambda s: f"{s['name']} ({show_symbol(s).strip()})")
        return
    rows = []
    for s in matches:
        first, last = max(1, s.start - args.context), min(len(lines), s.end + args.context)
        rows.extend({"line": n, "text": lines[n-1]} for n in range(first, last+1))
    emit(rows, args, header=f"{args.file}: {matches[0].name}" +
         (" (some ranges approximate)" if any(s.approximate for s in matches) else ""),
         render=lambda row: row["text"] if args.no_lines else f"{row['line']:>5} | {row['text']}")


def rg_value(item, *, path=False):
    if "text" in item:
        return item["text"]
    value = base64.b64decode(item["bytes"])
    return os.fsdecode(value) if path else value.decode("utf-8", errors="replace")


def format_matches(rows):
    groups = {}
    for row in rows:
        groups.setdefault(row["file"], {}).setdefault(row["symbol"], []).append(row)
    for file, scopes in groups.items():
        yield file
        for symbol, matches in scopes.items():
            yield f"  {symbol}"
            for row in matches:
                yield f"    L{row['line']}: {row['text']}"


def search(args):
    cmd = ["rg", "--no-config", "--json", "--sort=path"]
    for glob in args.glob:
        cmd.extend(["--glob", glob])
    cmd.extend(["-e", args.pattern, "--", args.path])
    rows, total = [], 0
    with tempfile.TemporaryFile() as diagnostics, subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=diagnostics) as proc:
        current, scopes = None, []
        for raw in proc.stdout:
            event = json.loads(raw)
            if event["type"] != "match":
                continue
            total += 1
            if args.max_matches and len(rows) >= args.max_matches:
                continue
            data = event["data"]
            file = rg_value(data["path"], path=True)
            line = data["line_number"]
            if file != current:
                current = file
                try:
                    scopes = [s for s in load(Path(file))[1] if s.kind != "binding"]
                except (OSError, UnicodeError):
                    scopes = []
            enclosing = min((s for s in scopes if s.start <= line <= s.end),
                            key=lambda s: (s.end - s.start, -s.depth), default=None)
            snippet = rg_value(data["lines"]).strip()
            if len(snippet) > 240:
                start = data["submatches"][0]["start"] if data["submatches"] else 0
                # rg submatch offsets are bytes, not Unicode character offsets.
                raw_line = rg_value(data["lines"])
                pos = len(raw_line.encode("utf-8")[:start].decode("utf-8", errors="ignore"))
                start = max(0, pos - (len(raw_line) - len(raw_line.lstrip())) - 70)
                snippet = ("…" if start else "") + snippet[start:start + 238] + (
                    "…" if start + 238 < len(snippet) else "")
            rows.append({"file": file, "symbol": enclosing.name if enclosing else "(file scope)",
                         "line": line, "text": snippet})
        if proc.wait() not in (0, 1):
            diagnostics.seek(0)
            raise ValueError(diagnostics.read(4096).decode("utf-8", errors="replace").strip()
                             or f"rg exited {proc.returncode}")
    emit(rows, args, total=total, header=f"{total} matched lines",
         hint="Narrow PATH or --glob, or raise --max-matches / --max-bytes (0 = unlimited).",
         format_rows=format_matches)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="verb", required=True)
    outline = sub.add_parser("outline")
    outline.add_argument("file", type=Path)
    target = sub.add_parser("sym")
    target.add_argument("file", type=Path)
    target.add_argument("symbol")
    target.add_argument("--context", type=nonnegative, default=0)
    target.add_argument("--no-lines", action="store_true")
    find = sub.add_parser("search")
    find.add_argument("pattern")
    find.add_argument("path")
    find.add_argument("--glob", action="append", default=[])
    find.add_argument("--max-matches", type=nonnegative, default=40)
    for cmd in (outline, target, find):
        add_output(cmd)
    args = parser.parse_args()
    try:
        if args.verb == "search":
            return search(args)
        lines, symbols, parser_name = load(args.file)
        if args.verb == "sym":
            return sym(args, lines, symbols)
        emit([asdict(s) for s in symbols], args, render=show_symbol,
             header=f"{args.file}: {len(lines)} lines, {len(symbols)} symbols ({parser_name})",
             hint="Use code-view sym FILE SYMBOL or --max-bytes 0 for the full outline.")
    except (OSError, ValueError, SyntaxError) as exc:
        return error(args, exc)


if __name__ == "__main__":
    raise SystemExit(main())
