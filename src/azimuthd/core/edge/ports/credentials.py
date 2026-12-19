from pathlib import Path
import json


def _strip_outer_quotes(v: str) -> str:
    s = v.strip()
    return s[1:-1] if len(s) >= 2 and s[0] == s[-1] and s[0] in ("'", '"') else s


def credentials(path):
    if not path: return {}
    target = Path(path)
    if not target.is_file(): return {}
    raw = target.read_text(encoding='utf-8', errors='replace')
    if raw.lstrip().startswith('{'): return json.loads(raw)
    lines = (ln[7:].strip() if ln.startswith('export ') else ln for ln in (r.strip() for r in raw.splitlines()) if ln and not ln.startswith('#'))
    return {k.strip(): _strip_outer_quotes(v) for line in lines for k, sep, v in (line.partition('='),) if sep and k.strip()}
