"""Deterministic PNG responses at the Slack browser-job boundary."""
from io import BytesIO

import pytest
from PIL import Image

from azimuthd.surfaces.slack.product.math import formula, paragraph
from azimuthd.surfaces.slack.product.math.service import RenderError


@pytest.fixture
def formula_job(monkeypatch):
    buffer = BytesIO()
    Image.new('RGB', (120, 40), 'white').save(buffer, format='PNG')
    page = (buffer.getvalue(), 120, 40)
    requests = []

    async def rasterize(config, script, request, validate, *, max_pixels, group_by_index=False):
        requests.append(request)
        entries = request['paragraphs'] if group_by_index else request['formulas']
        formulas = [f for p in entries for f in p['formulas']] if group_by_index else entries
        if any(r'\bogus' in f['latex'] for f in formulas):
            raise RenderError('formula_invalid')
        return [page for _ in entries]

    monkeypatch.setattr(formula, 'render_job', rasterize)
    monkeypatch.setattr(paragraph, 'render_job', rasterize)
    return requests
