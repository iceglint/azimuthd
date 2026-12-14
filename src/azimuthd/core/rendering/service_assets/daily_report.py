"""Validated daily-report input and server-owned HTML preparation."""

from __future__ import annotations

from decimal import Decimal
import html
import re
from typing import Any

from markdown_it import MarkdownIt


MAX_REPORT_BYTES = 512 * 1024
MAX_TITLE_CHARS = 200
MAX_METADATA = 16
MAX_CHARTS = 16
MAX_CHART_ROWS = 128
MAX_SERIES = 12
MAX_DETAILS = 24
REFERENCE = re.compile(r"[A-Za-z0-9_-]{1,40}\Z")
COLORS = (
    "#5a91b5",
    "#62a68f",
    "#c28b52",
    "#8b75b5",
    "#c66d6d",
    "#6f9b55",
    "#4f9aa5",
    "#a97891",
    "#8e8f55",
    "#657fbd",
    "#b47755",
    "#758c9a",
)


class DailyReportError(ValueError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _exact_fields(value: Any, *, required: set[str], optional: set[str] = set()) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise DailyReportError("invalid_daily_report")
    keys = set(value)
    if not required.issubset(keys) or keys - required - optional:
        raise DailyReportError("unknown_daily_report_field")
    return value


def _string(value: Any, *, maximum: int = 16_384, empty: bool = False) -> str:
    if not isinstance(value, str) or (not empty and not value.strip()) or len(value) > maximum:
        raise DailyReportError("invalid_daily_report")
    return value


def _decimal(value: Any) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise DailyReportError("invalid_chart_value")
    try:
        result = Decimal(str(value))
    except Exception:
        raise DailyReportError("invalid_chart_value") from None
    if (
        not result.is_finite()
        or result < 0
        or result > Decimal("1e30")
        or result.as_tuple().exponent < -6
    ):
        raise DailyReportError("invalid_chart_value")
    return result


def _display_number(value: Decimal) -> str:
    rendered = format(value, "f")
    if "." in rendered:
        rendered = rendered.rstrip("0").rstrip(".")
    integer, dot, fraction = rendered.partition(".")
    grouped = f"{int(integer):,}"
    return grouped + (dot + fraction if dot else "")


def _metadata(raw: Any) -> list[dict[str, str]]:
    if raw is None:
        return []
    if not isinstance(raw, list) or len(raw) > MAX_METADATA:
        raise DailyReportError("invalid_daily_report_metadata")
    result = []
    for item in raw:
        item = _exact_fields(item, required={"label", "value"})
        result.append({"label": _string(item["label"], maximum=80), "value": _string(item["value"], maximum=300)})
    return result


def _charts(raw: Any) -> list[dict[str, Any]]:
    if raw is None:
        return []
    if not isinstance(raw, list) or len(raw) > MAX_CHARTS:
        raise DailyReportError("invalid_daily_report_charts")
    seen_ids: set[str] = set()
    result: list[dict[str, Any]] = []
    for chart in raw:
        chart = _exact_fields(
            chart,
            required={"id", "title", "unit", "series", "rows"},
            optional={"description"},
        )
        chart_id = _string(chart["id"], maximum=40)
        if not REFERENCE.fullmatch(chart_id) or chart_id in seen_ids:
            raise DailyReportError("invalid_chart_reference")
        seen_ids.add(chart_id)
        series = chart["series"]
        if not isinstance(series, list) or not 1 <= len(series) <= MAX_SERIES:
            raise DailyReportError("invalid_daily_report_charts")
        series_keys: set[str] = set()
        rendered_series = []
        for index, item in enumerate(series):
            item = _exact_fields(item, required={"key", "label"})
            key = _string(item["key"], maximum=40)
            if not REFERENCE.fullmatch(key) or key in series_keys:
                raise DailyReportError("invalid_chart_series")
            series_keys.add(key)
            rendered_series.append({"key": key, "label": _string(item["label"], maximum=120), "color": COLORS[index % len(COLORS)]})
        rows = chart["rows"]
        if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_CHART_ROWS:
            raise DailyReportError("invalid_daily_report_charts")
        rendered_rows = []
        scale_max = Decimal(0)
        for row_index, row in enumerate(rows, start=1):
            row = _exact_fields(row, required={"label", "values"}, optional={"details"})
            values = row["values"]
            if not isinstance(values, list) or not 1 <= len(values) <= len(series):
                raise DailyReportError("invalid_chart_value")
            seen_series: set[str] = set()
            rendered_values = []
            for value in values:
                value = _exact_fields(value, required={"series", "value"}, optional={"missing_reason"})
                key = _string(value["series"], maximum=40)
                if key not in series_keys or key in seen_series:
                    raise DailyReportError("invalid_chart_series")
                seen_series.add(key)
                missing_reason = value.get("missing_reason")
                if value["value"] is None:
                    reason = _string(missing_reason, maximum=300) if missing_reason is not None else None
                    if reason is None:
                        raise DailyReportError("missing_chart_value_reason")
                    rendered_values.append({"series": key, "value": None, "display": "未知", "missing_reason": reason})
                else:
                    if missing_reason is not None:
                        raise DailyReportError("invalid_chart_value")
                    number = _decimal(value["value"])
                    scale_max = max(scale_max, number)
                    rendered_values.append({"series": key, "value": str(number), "display": _display_number(number), "missing_reason": None})
            details = row.get("details", [])
            if not isinstance(details, list) or len(details) > MAX_DETAILS:
                raise DailyReportError("invalid_chart_details")
            rendered_details = []
            for detail in details:
                detail = _exact_fields(detail, required={"label", "value"})
                rendered_details.append({"label": _string(detail["label"], maximum=100), "value": _string(detail["value"], maximum=300)})
            rendered_rows.append({"index": row_index, "label": _string(row["label"], maximum=160), "values": rendered_values, "details": rendered_details})
        result.append(
            {
                "id": chart_id,
                "title": _string(chart["title"], maximum=200),
                "description": _string(chart.get("description", ""), maximum=500, empty=True),
                "unit": _string(chart["unit"], maximum=80),
                "series": rendered_series,
                "rows": rendered_rows,
                "scale_max": str(scale_max),
                "scale_display": _display_number(scale_max),
            }
        )
    return result


def prepare_daily_report(payload: Any, resources: dict[str, tuple[str, str]]) -> dict[str, Any]:
    payload = _exact_fields(
        payload,
        required={"title", "markdown"},
        optional={"metadata", "bar_charts"},
    )
    title = _string(payload["title"], maximum=MAX_TITLE_CHARS)
    markdown = _string(payload["markdown"], maximum=MAX_REPORT_BYTES)
    if len(markdown.encode("utf-8")) > MAX_REPORT_BYTES:
        raise DailyReportError("daily_report_too_large")
    metadata = _metadata(payload.get("metadata"))
    charts = _charts(payload.get("bar_charts"))
    chart_ids = {chart["id"] for chart in charts}
    used_charts: list[str] = []
    used_resources: list[str] = []

    renderer = MarkdownIt("commonmark", {"html": False, "breaks": True}).enable("table")

    def image(tokens, index, _options, _env) -> str:
        token = tokens[index]
        source = token.attrGet("src") or ""
        label = token.content or "图片"
        if source.startswith("chart:"):
            ref = source[6:]
            if ref not in chart_ids or ref in used_charts:
                raise DailyReportError("invalid_chart_reference")
            used_charts.append(ref)
            return f'<span class="chart-slot" data-chart-ref="{html.escape(ref)}">{html.escape(label)}</span>'
        if source.startswith("resource:"):
            ref = source[9:]
            if ref not in resources or ref in used_resources:
                raise DailyReportError("invalid_resource_reference")
            used_resources.append(ref)
            return f'<span class="resource-slot" data-resource-ref="{html.escape(ref)}" data-alt="{html.escape(label)}"></span>'
        raise DailyReportError("unsupported_image_reference")

    renderer.renderer.rules["image"] = image
    body = renderer.render(markdown)
    if set(used_charts) != chart_ids or set(used_resources) != set(resources):
        raise DailyReportError("unused_report_resource")
    resource_rows = [
        {"ref": ref, "path": path, "mime": mime}
        for ref, (path, mime) in resources.items()
    ]
    return {
        "title": title,
        "metadata": metadata,
        "html": body,
        "charts": charts,
        "resources": resource_rows,
        "width": 1200,
        "max_height": 2000,
        "min_height": 128,
    }


def prepare_markdown(payload: Any, resources: dict[str, tuple[str, str]]) -> dict[str, Any]:
    """Validate the Markdown envelope; Node owns math-aware content parsing."""
    payload = _exact_fields(payload, required={"title", "markdown"}, optional={"metadata", "layout"})
    layout = payload.get("layout", "portrait")
    if layout not in ("portrait", "landscape"):
        raise DailyReportError("invalid_markdown_layout")
    markdown = _string(payload["markdown"], maximum=MAX_REPORT_BYTES)
    if len(markdown.encode("utf-8")) > MAX_REPORT_BYTES:
        raise DailyReportError("markdown_too_large")
    return {
        "title": _string(payload["title"], maximum=MAX_TITLE_CHARS),
        "metadata": _metadata(payload.get("metadata")),
        "markdown": markdown,
        "charts": [],
        "resources": [{"ref": ref, "path": path, "mime": mime} for ref, (path, mime) in resources.items()],
        # Restore the original QQ geometry; Slack explicitly opts into landscape.
        "width": 1200 if layout == "portrait" else 1600,
        "max_width": 2400,
        "page_height": 2000 if layout == "portrait" else 900,
        "max_height": 2000, "min_height": 128,
    }
