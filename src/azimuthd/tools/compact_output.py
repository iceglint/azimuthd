"""UTF-8 byte budgets shared by the compact local CLI views."""
import sys


def nonnegative(value):
    result = int(value)
    if result < 0:
        raise ValueError("expected a nonnegative integer")
    return result


def add_output(parser, default=8500, *, json=True):
    parser.add_argument("--max-bytes", type=nonnegative, default=default,
                        help="UTF-8 output budget (0 = unlimited)")
    if json:
        parser.add_argument("--json", action="store_true", help="emit a JSON view")


def write(text, budget=0, *, stream=None):
    stream = sys.stdout if stream is None else stream
    payload = text.encode("utf-8", errors="backslashreplace")
    if budget:
        payload = payload[:budget].decode("utf-8", errors="ignore").encode("utf-8")
    stream.buffer.write(payload)


def emit(rows, args, *, header="", hint="Use --max-bytes 0 for full output.",
         total=None, render=str, format_rows=None):
    """Fit whole rows, including the omission notice, in the output budget."""
    import json

    total = len(rows) if total is None else total

    def view(n):
        omitted = total - n
        if args.json:
            result = {"total": total, "shown": n, "omitted": omitted, "rows": rows[:n]}
            if header:
                result["summary"] = header
            if omitted:
                result["hint"] = hint
            return json.dumps(result, ensure_ascii=False, separators=(",", ":")) + "\n"
        lines = [header] if header else []
        lines.extend(format_rows(rows[:n]) if format_rows else map(render, rows[:n]))
        if omitted:
            lines.append(f"… {omitted} omitted. {hint}")
        return "\n".join(lines) + "\n"

    budget = args.max_bytes
    if not budget:
        write(view(len(rows)))
        return
    # Check bounded prefixes first rather than serializing arbitrarily large
    # inputs just to discard them. Each row needs at least one output byte.
    def size(output):
        return len(output.encode("utf-8", errors="backslashreplace"))

    upper = min(len(rows), budget)
    result = view(upper)
    if size(result) <= budget:
        write(result)
        return
    lo, hi = 0, upper
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if size(view(mid)) <= budget:
            lo = mid
        else:
            hi = mid - 1
    result = view(lo)
    if size(result) > budget and args.json:
        result = json.dumps({"omitted": total}, separators=(",", ":"))
        if size(result) > budget:
            result = "{}" if budget >= 2 else "0"
    elif size(result) > budget and total:
        notice = f"… {total} omitted. {hint}\n"
        if size(notice) <= budget:
            result = notice
    write(result, budget)


def error(args, exc):
    emit([], args, header=f"error: {exc}")
    return 2
