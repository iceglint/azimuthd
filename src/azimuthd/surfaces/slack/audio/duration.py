"""One integer-second budget convention for metadata, decoding and watchdogs."""


def exclusive_duration_limit(max_seconds):
    # Slack clips can have a fractional container tail beyond a whole-minute
    # recording boundary. Permit that fraction without rounding or cutting PCM.
    return max_seconds + 1


def duration_exceeded(seconds, max_seconds):
    return seconds >= exclusive_duration_limit(max_seconds)
