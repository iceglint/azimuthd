"""Current QQ voice selection and transcript provenance; no realtime transport."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import tempfile
import uuid
from typing import Any

from cortex_qq.protocol.attachments import history_media_references


async def current_voice_text(task: dict[str, Any], attachments, transcriber, audit=None, qq=None) -> list[dict[str, Any]]:
    raw = task.get("inbound_json") or {}
    try:
        inbound = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return []
    if not isinstance(inbound, dict):
        return []
    metadata = inbound.get("metadata") or {}
    if not isinstance(metadata, dict):
        return []
    parts = metadata.get("parts") or []
    voices = [x for x in history_media_references({"metadata": metadata}) if x["kind"] == "voice"]
    transcripts = [x for x in parts if isinstance(x, dict) and x.get("type") == "voice_transcript"]
    results = []
    for position, voice in enumerate(voices):
        known = transcripts[position] if len(transcripts) == len(voices) else {}
        text = str(known.get("text") or "").strip()
        if audit:
            audit.record(task, voice['index'], 'qq', 'ok' if known.get('status') == 'ok' and text else 'unavailable', text=text,
                         native_status=known.get('status'), reference=voice)
            audit.record(task, voice['index'], 'audio', 'unavailable', reference=voice, reason='not_acquired_transcript_preferred')
            cached = (await audit.shared_available(qq, task, voice['index']) if qq else audit.available(task, voice['index'])) if not (known.get('status') == 'ok' and text) else None
            if cached and not (known.get('status') == 'ok' and text):
                results.append(cached)
                continue
        if known.get("status") == "ok" and text:
            results.append({"index": voice["index"], "status": "ok", "source": "QQ", "text": text})
            continue
        material_task = {**task, '_voice_audit_attempt_id': str(task['task_id']) + ':' + uuid.uuid4().hex}
        if audit:
            audit.record(material_task, voice['index'], 'codex', 'pending', text='')
            audit.record(material_task, voice['index'], 'audio', 'pending', reference=voice)
        downloaded = False
        try:
            if attachments is None:
                raise RuntimeError("voice_download_unavailable")
            try:
                async with asyncio.timeout(150):
                    content = await attachments.current_voice_content(material_task, voice)
                    downloaded = True
            except TimeoutError as exc:
                raise RuntimeError("voice_download_timeout") from exc
            with tempfile.TemporaryDirectory(prefix="qq-voice-") as directory:
                path = Path(directory) / "recording.wav"
                path.write_bytes(content)
                text = (await transcriber.transcribe(path)).strip()
                if not text:
                    raise RuntimeError("voice_no_speech")
            if audit:
                audit.record(material_task, voice['index'], 'codex', 'ok', text=text)
            source = str(getattr(transcriber, 'last_display_source', '') or 'Codex实时语音')
            results.append({"index": voice["index"], "status": "ok", "source": source, "text": text})
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # No URLs, source locators, account errors or arbitrary exception text in prompt.
            kind = str(exc) if str(exc).startswith("voice_") and len(str(exc)) < 70 else type(exc).__name__
            if audit:
                audit.record(material_task, voice['index'], 'codex', 'unavailable', error_kind=kind, text='')
                if not downloaded:
                    audit.record(material_task, voice['index'], 'audio', 'failed', error_kind=kind, reference=voice)
            results.append({"index": voice["index"], "status": "unavailable", "error_kind": kind, "text": ""})
    if audit:
        for result in results:
            audit.record(task, result['index'], 'input', result['status'], selected_source=result.get('source'), text=result.get('text',''), stage='prepared_input')
    return results


def voice_prompt(results: list[dict[str, Any]]) -> str:
    lines = []
    for item in results:
        if item["status"] == "ok":
            lines.append(f"[语音{item['index']}转写；来源：{item['source']}；可能存在识别错误]\n{item['text']}")
        else:
            reason = {
                "voice_timeout": "识别超时", "TimeoutError": "处理超时",
                "voice_download_timeout": "录音下载超时",
                "voice_prepare_timeout": "语音识别连接准备超时",
                "voice_playback_timeout": "音频传输或转写结果等待超时",
                "voice_provider_capacity": "云端语音识别额度已耗尽，本地语音模型也未成功",
                "voice_dependencies_missing": "语音组件尚未安装",
                "voice_login_unavailable": "语音服务登录不可用",
                "voice_no_speech": "未识别出清晰语音",
            }.get(item["error_kind"], "录音下载或识别服务暂不可用")
            lines.append(f"[语音{item['index']}未能识别：{reason}。本段没有可用文字，请明确告知用户并请其重试或补充文字，不要猜测语音内容。]")
    return "\n\n".join(lines)


def apply_voice_snapshot(snapshot: dict[str, Any], results: list[dict[str, Any]]) -> None:
    current = snapshot.get("current")
    if not isinstance(current, dict) or not results:
        return
    # Keep media identity and independent recent/reply parts, but don't attach the
    # already processed current recording to an ordinary text/image-only model.
    indexed = {x["index"]: x for x in results}
    for part in current.get("parts") or []:
        if not isinstance(part, dict) or part.get("kind") != "voice":
            continue
        result = indexed.get(part.get("media_index"))
        if result is not None:
            part["transcript"] = {"status": result["status"], "text": result["text"], "source": result.get("source")}
            part["materialization_status"] = "transcript_only"
            part.pop("local_path", None)
    original = str(current.get('text') or '')
    previous = current.get('voice_projection_text')
    if previous and original.endswith('\n\n' + previous):
        original = original[:-(len(previous) + 2)]
    current['text'] = original + '\n\n' + voice_prompt(results)
