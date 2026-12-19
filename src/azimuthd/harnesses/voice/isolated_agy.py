"""Slack ASR error/source vocabulary over the single isolated AGY implementation."""
from azimuthd.harnesses.voice.transcription import AgyVoiceTranscriber as _AgyVoiceTranscriber, VoiceUnavailable, DEFAULT_AGY_EXECUTABLE, DEFAULT_AGY_VOICE_MODEL, FALLBACK_AGY_VOICE_MODEL, AGY_VOICE_SCHEMA, AGY_DENIED_PERMISSIONS, recording_playback_budget as _playback_budget, _strip_json_fence, _is_agy_auth_error, _terminate_process_group
from azimuthd.tools.process.executable import executable_prefix as _executable_prefix


class AgyVoiceTranscriber(_AgyVoiceTranscriber):
    # Preserve the Slack caller's recorded source and public diagnostic codes.
    source = "agy-gemini"
    timeout_error = "voice_playback_timeout"

    def missing_executable_error(self, binary):
        return "voice_login_unavailable" if binary == DEFAULT_AGY_EXECUTABLE else "voice_session_ended"
