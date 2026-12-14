"""Read-only AGY registry and HOME mapping, shared by the runtime and trace tools."""
import hashlib
import json
from pathlib import Path
import re


ACCOUNT_ID = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]*')


def valid_account_id(value):
    return isinstance(value, str) and ACCOUNT_ID.fullmatch(value) is not None


def account_token(home) -> Path:
    return Path(home) / '.gemini/antigravity-cli/antigravity-oauth-token'


def read_accounts(path: Path, *, exclude_home=None) -> list:
    """Return signed-in alternate accounts, excluding the one already in use."""
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError):
        return []
    accounts = data.get('accounts') if isinstance(data, dict) else None
    if not isinstance(accounts, dict):
        return []
    excluded = Path(exclude_home).expanduser().resolve() if exclude_home else None
    found = []
    for account_id, entry in sorted(accounts.items()):
        if not valid_account_id(account_id) or not isinstance(entry, dict) or entry.get('enabled') is False:
            continue
        if entry.get('primary') is True:
            # 主账号已经通过会话自带的 HOME 在使用，不再作为“备用”重复加入。
            continue
        home = entry.get('home')
        if not home:
            continue
        token = account_token(home)
        if excluded is not None and Path(home).expanduser().resolve() == excluded:
            continue
        if not token.is_file():
            continue
        found.append({'id': str(account_id), 'home': str(Path(home).expanduser()),
                      'email': str(entry.get('email') or '')})
    return found


def public_accounts_root(primary_home) -> Path:
    return Path(primary_home).expanduser().parent / 'agy-accounts'


def public_account_home(primary_home, account_id) -> Path:
    if not valid_account_id(account_id):
        raise ValueError('invalid AGY account ID')
    return public_accounts_root(primary_home) / account_id


def private_account_home(account, primary_home) -> Path:
    primary = Path(primary_home).expanduser().resolve()
    digest = hashlib.sha1(str(primary).encode('utf-8')).hexdigest()[:12]
    return Path(account['home']).expanduser() / 'homes' / digest


def gemini_api_account_home(primary_home, registry, *, public) -> Path:
    """Locate the API HOME without loading credentials or materializing it."""
    if public:
        return public_account_home(Path(primary_home).expanduser().resolve(), 'gemini-api')
    return private_account_home({'home': Path(registry).parent / 'gemini-api'}, primary_home)
