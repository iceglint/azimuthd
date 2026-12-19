"""Local ingress/egress filters for onboarding; references are never credentials."""
import re

SECRET = re.compile(
    r"""(?ix)
    -----BEGIN [^-\n]*PRIVATE[ ]KEY-----[\s\S]*?(?:-----END [^-\n]*PRIVATE[ ]KEY-----|\Z)
    | \b(?:sk-(?:proj-|ant-)?[a-z0-9_-]{10,}|xox[baprs]-[a-z0-9-]{10,}
          |gh[pousr]_[a-z0-9_]{12,}|github_pat_[a-z0-9_]{12,}|AKIA[A-Z0-9]{16}
          |eyJ[a-z0-9_-]+\.[a-z0-9_-]+\.[a-z0-9_-]+)
    | \b(?:bearer|basic)\s+[a-z0-9_./+=-]{6,}
    | (?:[a-z][a-z0-9+.-]*://)[^\s/@]+:[^\s/@]+@
    | (?:\b(?:password|passwd|secret|api[_ -]?key|(?:access[_ -]?)?token|authorization|
               session[_ -]?cookie|credential)s?\b|密码|密钥|令牌|凭据)
      ["']?[ \t]*(?:[:=：]|\bis\b|是)[^\n]*
    """)
SUSPECT = re.compile(
    r'(?i)\b(?:my|our|the)\s+(?:password|api key|secret|access token|credentials?)\b'
    r'|(?:我的|这个)(?:密码|密钥|令牌|凭据)|-----BEGIN [^-\n]*PRIVATE KEY|\b(?:export|set)\s+\w*(?:KEY|TOKEN|SECRET)\s*=')
LABEL = re.compile(r'[A-Za-z0-9._:-]{1,160}')


def sanitized(text):
    cleaned = SECRET.sub('[redacted]', text)
    # An unstructured declaration may span lines or contain unlabeled fragments;
    # keep the entire candidate/evidence locally instead of guessing.
    if SUSPECT.search(cleaned) or (cleaned != text and '\n' in cleaned):
        return None
    return cleaned


def safe_ref(value):
    return isinstance(value, str) and LABEL.fullmatch(value) and not SECRET.search(value)
