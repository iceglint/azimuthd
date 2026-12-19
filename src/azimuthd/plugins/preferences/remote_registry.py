"""HTTP registry adapter; each read is fresh and writes are one explicit CAS."""
import copy
import json
from pathlib import Path
import httpx


class RegistryConflict(ValueError):
    pass


class RegistryUnavailable(RuntimeError):
    pass


def request(cfg, method, payload=None):
    headers = {}
    credential = cfg.get('credential_source')
    if credential:
        # Filled from the existing remote transport configuration; no token is copied.
        try:
            settings = json.loads(Path(credential).read_text())
            token = settings['platforms']['qq']['api_key']
        except (OSError, ValueError, KeyError, TypeError):
            raise RegistryUnavailable('registry credential source unavailable') from None
        if not isinstance(token, str) or not token:
            raise RegistryUnavailable('registry credential source has no QQ api_key')
        headers['Authorization'] = 'Bearer ' + token
    try:
        response = httpx.request(method, cfg['registry_url'], headers=headers,
                                 json=payload, timeout=cfg.get('registry_http_timeout', 10))
    except httpx.HTTPError as exc:
        raise RegistryUnavailable('registry transport unavailable: ' + type(exc).__name__) from None
    if response.status_code == 409:
        raise RegistryConflict('preferences revision changed')
    if response.status_code != 200:
        raise RegistryUnavailable('registry HTTP ' + str(response.status_code))
    if len(response.content) > 1_000_000:
        raise RegistryUnavailable('registry response exceeds size budget')
    try:
        data = response.json()
        from azimuthd.plugins.preferences import profiles
        profiles.validate(data)
        if (data['team_id'], data['owner_user_id']) != (cfg['team_id'], cfg['owner_user_id']):
            raise ValueError('preferences owner/team mismatch')
        return data
    except (ValueError, TypeError, KeyError) as exc:
        raise RegistryUnavailable('registry response invalid: ' + str(exc)) from None


def update(cfg, mutate, expected_revision=None):
    # Registration callers without a frozen revision may retry one CAS conflict.
    # Model promotion always supplies expected_revision and is never replayed here.
    attempts = 2 if expected_revision is None else 1
    for attempt in range(attempts):
        prior = request(cfg, 'GET')
        if expected_revision is not None and prior['revision'] != expected_revision:
            raise RegistryConflict('preferences revision changed')
        data = copy.deepcopy(prior)
        mutate(data)
        if data == prior:
            return prior
        try:
            return request(cfg, 'PUT', {'expected_revision': prior['revision'], 'snapshot': data})
        except RegistryConflict:
            if attempt + 1 == attempts:
                raise
