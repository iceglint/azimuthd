from __future__ import annotations

from io import BytesIO
import json
import os
from pathlib import Path
import zipfile

import httpx
import pytest
from PIL import Image

from azimuthd.core.capabilities.media.rendering.service_assets import app as service
from azimuthd.core.capabilities.media.rendering.service_assets.daily_report import DailyReportError, prepare_daily_report


REAL_BROWSER = os.environ.get("RENDER_SERVICE_REAL_BROWSER_TEST") == "1"


def report_payload() -> dict:
    return {
        "title": "模型观察日报",
        "metadata": [{"label": "日期", "value": "2026-09-16"}],
        "markdown": "# 今日观察\n\n正文完整保留。\n\n![用量](chart:usage)",
        "bar_charts": [
            {
                "id": "usage",
                "title": "Controller 用量分布",
                "description": "所有柱条使用同一尺度。",
                "unit": "Token",
                "series": [
                    {"key": "sol", "label": "gpt-5.6-sol"},
                    {"key": "future", "label": "future-model"},
                ],
                "rows": [
                    {
                        "label": "rex",
                        "values": [{"series": "sol", "value": 1000}],
                        "details": [{"label": "输入", "value": "900"}],
                    },
                    {"label": "zero", "values": [{"series": "sol", "value": 0}]},
                    {
                        "label": "unknown",
                        "values": [{"series": "future", "value": None, "missing_reason": "上游未返回"}],
                    },
                    {
                        "label": "mixed",
                        "values": [
                            {"series": "sol", "value": "12.5"},
                            {"series": "future", "value": 2},
                        ],
                    },
                ],
            }
        ],
    }


def write_png(path: Path, *, width: int, height: int) -> None:
    Image.new("RGB", (width, height), "#fbfaf6").save(path, format="PNG")


def test_prepare_daily_report_preserves_zero_missing_and_unknown_models():
    prepared = prepare_daily_report(report_payload(), {})
    chart = prepared["charts"][0]
    assert chart["scale_max"] == "1000"
    assert chart["rows"][1]["values"][0] == {
        "series": "sol",
        "value": "0",
        "display": "0",
        "missing_reason": None,
    }
    assert chart["rows"][2]["values"][0]["missing_reason"] == "上游未返回"
    assert chart["series"][1]["label"] == "future-model"
    assert "chart-slot" in prepared["html"]


def test_missing_value_requires_reason_and_zero_does_not_accept_one():
    payload = report_payload()
    payload["bar_charts"][0]["rows"][2]["values"][0].pop("missing_reason")
    with pytest.raises(DailyReportError, match="missing_chart_value_reason"):
        prepare_daily_report(payload, {})

    payload = report_payload()
    payload["bar_charts"][0]["rows"][1]["values"][0]["missing_reason"] = "not missing"
    with pytest.raises(DailyReportError, match="invalid_chart_value"):
        prepare_daily_report(payload, {})

    payload = report_payload()
    payload["bar_charts"][0]["rows"][0]["values"][0]["value"] = "1e31"
    with pytest.raises(DailyReportError, match="invalid_chart_value"):
        prepare_daily_report(payload, {})


def test_usage_example_labels_historical_and_synthetic_rows_honestly():
    example_path = Path(__file__).parent / "examples" / "daily-report-usage.json"
    payload = json.loads(example_path.read_text(encoding="utf-8"))
    rows = {row["label"]: row for row in payload["bar_charts"][0]["rows"]}

    assert payload["metadata"][2]["value"] == "合成样本"
    assert "tiny、zero、missing、mixed 是显式合成的边界测试行" in payload["markdown"]
    assert rows["workspace-1"]["values"] == [{"series": "sol", "value": 1200}]


def test_external_images_and_unused_resources_are_rejected():
    payload = {"title": "x", "markdown": "![x](https://example.com/x.png)"}
    with pytest.raises(DailyReportError, match="unsupported_image_reference"):
        prepare_daily_report(payload, {})
    payload = {"title": "x", "markdown": "正文"}
    with pytest.raises(DailyReportError, match="unused_report_resource"):
        prepare_daily_report(payload, {"x": ("/tmp/x.png", "image/png")})


@pytest.mark.asyncio
async def test_catalog_lists_daily_report_without_changing_tool_trace():
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/v1/renderers")
    assert response.status_code == 200
    assert response.json()["renderers"] == [
        {"name": "tool-trace", "version": 1, "request": "multipart/form-data", "response": "application/zip"},
        {"name": "tool-trace", "version": 2, "request": "multipart/form-data", "response": "application/zip"},
        {"name": "daily-report", "version": 1, "request": "multipart/form-data", "response": "application/zip"},
        {"name": "markdown", "version": 1, "request": "multipart/form-data", "response": "application/zip"},
    ]


@pytest.mark.asyncio
async def test_daily_report_route_returns_manifest_and_cleans_resources(tmp_path, monkeypatch):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path)
    monkeypatch.setattr(service.worker, "busy", False)
    observed = {}

    async def fake_render(input_path: Path, output_dir: Path, *, renderer: str, version: int, max_pages: int):
        assert (renderer, version, max_pages) == ("daily-report", 1, service.MAX_PAGES)
        payload = json.loads(input_path.read_text(encoding="utf-8"))
        observed["resource"] = Path(payload["resources"][0]["path"])
        assert observed["resource"].is_file()
        write_png(output_dir / "page-001.png", width=1200, height=760)
        return {
            "status": "ok",
            "pages": [{"name": "page-001.png", "width": 1200, "height": 760}],
            "evidence": {"text_preserved": True, "characters": 42, "page_count": 1, "overflow_checked": True, "orphan_headings_checked": True},
            "generation": 4,
        }

    monkeypatch.setattr(service.worker, "render", fake_render)
    image = BytesIO()
    Image.new("RGB", (20, 10), "#5a91b5").save(image, format="PNG")
    payload = {"title": "资源测试", "markdown": "# 正文\n\n![现有图表](resource:chart)"}
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/daily-report/v1/render",
            files=[
                ("payload", ("payload.json", json.dumps(payload), "application/json")),
                ("resource.chart", ("chart.png", image.getvalue(), "image/png")),
            ],
        )
    assert response.status_code == 200
    with zipfile.ZipFile(BytesIO(response.content)) as archive:
        assert archive.namelist() == ["manifest.json", "page-001.png"]
        manifest = json.loads(archive.read("manifest.json"))
        assert manifest["renderer"] == "daily-report"
        assert manifest["pages"][0]["height"] == 760
        assert manifest["evidence"]["text_preserved"] is True
    assert not observed["resource"].exists()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.skipif(not REAL_BROWSER, reason="set RENDER_SERVICE_REAL_BROWSER_TEST=1 for real daily-report rendering")
@pytest.mark.asyncio
async def test_real_daily_report_worker_renders_native_chart_and_shrinks_page(tmp_path):
    await service.worker.stop()
    request_root = tmp_path / "request"
    output = request_root / "output"
    output.mkdir(parents=True)
    prepared = prepare_daily_report(report_payload(), {})
    input_path = request_root / "payload.json"
    input_path.write_text(json.dumps(prepared, ensure_ascii=False), encoding="utf-8")
    table_output = request_root / "table-output"
    table_output.mkdir()
    table_rows = "\n".join(
        f"| {index:03d} | Controller {index:03d} | 完整保留 |"
        for index in range(1, 96)
    )
    table_payload = {
        "title": "table",
        "markdown": (
            "# 表格分页\n\n"
            "| 编号 | 对象 | 状态 |\n"
            "| --- | --- | --- |\n"
            f"{table_rows}\n\n"
            "尾部完整。"
        ),
    }
    table_input_path = request_root / "table-payload.json"
    table_input_path.write_text(
        json.dumps(prepare_daily_report(table_payload, {}), ensure_ascii=False),
        encoding="utf-8",
    )
    try:
        await service.worker.start()
        result = await service.worker.render(
            input_path,
            output,
            renderer="daily-report",
            version=1,
            max_pages=service.MAX_PAGES,
        )
        table_result = await service.worker.render(
            table_input_path,
            table_output,
            renderer="daily-report",
            version=1,
            max_pages=service.MAX_PAGES,
        )
    finally:
        await service.worker.stop()
    assert result["evidence"]["text_preserved"] is True
    assert result["evidence"]["overflow_checked"] is True
    assert result["evidence"]["orphan_headings_checked"] is True
    assert result["pages"][0]["width"] == 1200
    assert service.MIN_DAILY_REPORT_PAGE_HEIGHT <= result["pages"][0]["height"] < 2000
    assert (output / "page-001.png").is_file()
    assert table_result["evidence"]["text_preserved"] is True
    assert len(table_result["pages"]) >= 2
    assert service.MIN_DAILY_REPORT_PAGE_HEIGHT <= table_result["pages"][-1]["height"] < 420
    with Image.open(table_output / table_result["pages"][-1]["name"]) as page:
        assert page.size == (1200, table_result["pages"][-1]["height"])
