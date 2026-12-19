from pathlib import Path

import pytest

from azimuthd.core.capabilities.media.rendering.service_assets.client import RenderServiceClient


def test_client_accepts_only_plain_loopback():
    RenderServiceClient("http://127.0.0.1:8792")
    RenderServiceClient("http://[::1]:8792")
    with pytest.raises(ValueError, match="loopback"):
        RenderServiceClient("http://example.com:8792")


def test_preview_read_rejects_symlink_and_oversized_file(tmp_path):
    source = tmp_path / "source.png"
    source.write_bytes(b"png")
    link = tmp_path / "link.png"
    link.symlink_to(source)
    with pytest.raises(OSError):
        RenderServiceClient._read_preview(link)

    oversized = tmp_path / "oversized.png"
    with oversized.open("wb") as output:
        output.truncate(8 * 1024 * 1024 + 1)
    with pytest.raises(ValueError, match="bounded regular file"):
        RenderServiceClient._read_preview(oversized)


def test_preview_read_accepts_bounded_regular_file(tmp_path):
    source = Path(tmp_path) / "source.png"
    source.write_bytes(b"png")
    assert RenderServiceClient._read_preview(source) == b"png"
