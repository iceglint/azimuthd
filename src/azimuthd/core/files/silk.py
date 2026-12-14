"""Shared SILK v3 decoding, including QQ-prefixed streams."""
import asyncio
import importlib.util
import io
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import wave


class SilkError(ValueError):
    def __init__(self, status, code):
        self.status, self.code = status, code
        super().__init__(code)


def is_silk_v3(data):
    return data.startswith((b"#!SILK_V3", b"\x02#!SILK_V3"))


def silk_has_complete_packets(data):
    # The native decoder can write concealment samples even for a header-only
    # stream. Check packet boundaries before treating its output as speech.
    pos = 10 if data.startswith(b"\x02") else 9
    has_payload = False
    while pos + 2 <= len(data):
        size = int.from_bytes(data[pos:pos + 2], "little")
        pos += 2
        if size == 0xffff:
            break
        pos += size
        has_payload |= size > 0
    return has_payload and pos == len(data)


async def voice_wav(data, limit=None, timeout=None, directory=None):
    if data.startswith(b"RIFF") and data[8:12] == b"WAVE":
        return data
    if not is_silk_v3(data):
        raise SilkError(415, "voice_format_unsupported")
    if importlib.util.find_spec("pilk") is None:
        raise SilkError(415, "silk_decoder_unavailable")
    if not silk_has_complete_packets(data):
        raise SilkError(422, "silk_decode_failed")
    # Isolate the optional native decoder behind a wall-clock and output file
    # limit. The standard library wraps its raw mono PCM as WAV without ffmpeg.
    code = """
import resource, sys
if sys.argv[1] != 'None':
    resource.setrlimit(resource.RLIMIT_FSIZE, (int(sys.argv[1]),) * 2)
import pilk
pilk.decode('input.silk', 'output.pcm', pcm_rate=24000)
"""
    with TemporaryDirectory(prefix="decode-", dir=directory) as tmp:
        Path(tmp, "input.silk").write_bytes(data)
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "-c", code, str(limit), cwd=tmp,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            async with asyncio.timeout(timeout):
                rc = await process.wait()
        except TimeoutError as exc:
            raise SilkError(504, "silk_decode_timeout") from exc
        finally:
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
                await process.wait()
        pcm = Path(tmp, "output.pcm")
        if rc or not pcm.is_file() or not pcm.stat().st_size or pcm.stat().st_size % 2:
            raise SilkError(422, "silk_decode_failed")
        if limit is not None and pcm.stat().st_size + 44 > limit:
            raise SilkError(413, "media_too_large")
        output = io.BytesIO()
        with wave.open(output, "wb") as wav, pcm.open("rb") as stream:
            wav.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
            while chunk := stream.read(65536):
                wav.writeframesraw(chunk)
        return output.getvalue()
