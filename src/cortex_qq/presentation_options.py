"""QQ-owned presentation metadata and merged-forward preview validation."""
import json


def presentation_options(part):
    if not part.source.startswith('qq:presentation:'):
        return {}
    try:
        parsed = json.loads(part.source.removeprefix('qq:presentation:'))
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def normalize_forward_meta(raw):
    """Validate and normalize optional merged-forward preview metadata."""
    if raw is None:
        return None
    if hasattr(raw, 'model_dump'):
        raw = raw.model_dump(mode='json', exclude_none=True)
    if not isinstance(raw, dict):
        raise ValueError('qq_forward_meta must be a JSON object')
    allowed = {'source', 'summary', 'prompt', 'news'}
    extra = set(raw) - allowed
    if extra:
        raise ValueError('qq_forward_meta unsupported fields: ' + ', '.join(sorted(extra)))
    result = {}
    for field in ('source', 'summary', 'prompt'):
        value = raw.get(field)
        if value is None:
            continue
        if not isinstance(value, str):
            raise ValueError(f'qq_forward_meta.{field} must be a string')
        cleaned = value.strip()
        if cleaned:
            result[field] = cleaned
    if raw.get('news') is not None:
        news_raw = raw['news']
        if not isinstance(news_raw, list):
            raise ValueError('qq_forward_meta.news must be a list of strings')
        lines = []
        for item in news_raw:
            if isinstance(item, str):
                text = item.strip()
            elif isinstance(item, dict) and isinstance(item.get('text'), str):
                text = item['text'].strip()
            else:
                raise ValueError('qq_forward_meta.news items must be strings')
            if text:
                lines.append(text)
        if lines:
            result['news'] = lines
    return result or None


def option_keys(part):
    return set(presentation_options(part))
