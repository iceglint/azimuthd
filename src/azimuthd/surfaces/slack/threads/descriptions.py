"""Select one visible task sentence, preserving the source's actual wording."""
import re


def sentence(text, internal_label=''):
    if not isinstance(text, str):
        return None
    for line in text.splitlines():
        line = re.sub(r'^\s*(?:#{1,6}\s+|[-*+]\s+|\d+[.)]\s+)', '', line).strip()
        line = line.strip('*')
        if not line or line.strip('`') == internal_label:
            continue
        if re.match(r'^(?:/root(?:/|$)|状态\s*[:：]|任务名\s*[:：]|子任务\s*[:：]|agent[_ ]?id\s*[:：])', line, re.I):
            continue
        if line in ('任务说明：', '任务说明:', '任务：', 'Task:', 'Instructions:'):
            continue
        line = re.sub(r'^(?:我会|我将|我先|I will\s+|I\x27ll\s+)', '', line, flags=re.I)
        line = re.split(r'(?<=[。！？!?])|(?<=\.)\s+', line, maxsplit=1)[0].strip()
        line = line.rstrip('：:')
        if not line:
            continue
        if len(line) > 160:
            line = line[:157].rstrip() + '…'
        if line[-1] not in '。！？.!?…':
            line += '。' if re.search(r'[\u3400-\u9fff]', line) else '.'
        return line
    return None
