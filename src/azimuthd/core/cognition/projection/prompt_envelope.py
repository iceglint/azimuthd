"""Quote reserved host-envelope anchors in projected message text."""
import re


_ANCHOR = re.compile(
    r'^\s*(?:CONTROLLER_TASK_CONTEXT_V1|Admitted Slack input context:|\[/?CORTEX-REBUILT-CONTEXT\]|\[cortex-input:|\[ctx-hint\] |\[/?(?:[A-Z0-9_]+_BEHAVIOR_SNAPSHOT'
    r'|GROUP_TOPIC_RADAR_V1\b|WORKSPACE_TUNING_LIVE\b|Cortex task API\]'
    r'|QQ_VIEW_PURE\b|SERVER-INFRASTRUCTURE-CONTEXT\b|CONTENT_REFUSAL_RETRY_DIRECTIVE\b))'
)


def quote_message_anchors(text: str) -> str:
    return ''.join('> ' + line if _ANCHOR.match(line) else line
                   for line in text.splitlines(keepends=True))
