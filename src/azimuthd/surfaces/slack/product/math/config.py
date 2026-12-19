"""Explicit upload transport configuration, guarded and independent of ingress."""
import argparse
import json
from pathlib import Path
from urllib.parse import urlsplit

DEFAULT_IMAGE_THRESHOLD = 15


def image_threshold(policy):
    value = policy.get('full_image_threshold', DEFAULT_IMAGE_THRESHOLD)
    if type(value) is not int or value < 0:
        raise ValueError('invalid_full_image_threshold')
    return value


def configure_threshold(path, value):
    from azimuthd.surfaces.slack.product.ops.incident_config_guard import mutate_guarded_config
    image_threshold({'full_image_threshold': value})
    actual, health = mutate_guarded_config(
        path, lambda cfg: cfg.setdefault('math_rendering', {}).__setitem__('full_image_threshold', value)
    )
    return {'ok': True, 'full_image_threshold': image_threshold(actual['math_rendering']),
            'saved': True, 'configuration_health': health}


def threshold_main():
    from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
    parser = argparse.ArgumentParser(description='Switch dense mixed replies to md-img before upload.')
    parser.add_argument('--config', default=str(RUNTIME_ROOT / 'config.json'))
    parser.add_argument('--threshold', type=int, help='Visible image pages; 0 disables automatic switching.')
    args = parser.parse_args()
    if args.threshold is None:
        cfg = json.loads(Path(args.config).read_text())
        result = {'ok': True, 'full_image_threshold': image_threshold(cfg.get('math_rendering', {})),
                  'saved': False}
    else:
        result = configure_threshold(args.config, args.threshold)
    print(json.dumps(result, ensure_ascii=False))


def validate_proxy(value):
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError('invalid_upload_proxy')
    try:
        parsed = urlsplit(value)
        port = parsed.port
        valid = (parsed.scheme in ('http', 'https') and parsed.hostname
                 and parsed.username is None and parsed.password is None
                 and parsed.path in ('', '/') and not parsed.query and not parsed.fragment
                 and (port is None or 1 <= port <= 65535))
    except ValueError:
        valid = False
    if not valid:
        raise ValueError('invalid_upload_proxy')
    return value


def bind_client(web, cfg):
    policy = cfg.get('math_rendering', {})
    web._math_upload_proxy = (validate_proxy(policy['upload_proxy']) if 'upload_proxy' in policy
                              else getattr(web, 'proxy', None))


def configure(path, *, proxy=None, clear=False):
    from azimuthd.surfaces.slack.product.ops.incident_config_guard import mutate_guarded_config

    def _mutate(cfg):
        policy = cfg.setdefault('math_rendering', {})
        if clear:
            policy.pop('upload_proxy', None)
        else:
            policy['upload_proxy'] = validate_proxy(proxy)

    actual, health = mutate_guarded_config(path, _mutate)
    return {'ok': True, 'upload_proxy': actual['math_rendering'].get('upload_proxy'),
            'saved': True, 'configuration_health': health}


def main():
    from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', default=str(RUNTIME_ROOT / 'config.json'))
    option = parser.add_mutually_exclusive_group()
    option.add_argument('--proxy')
    option.add_argument('--clear', action='store_true')
    args = parser.parse_args()
    if args.proxy is None and not args.clear:
        cfg = json.loads(Path(args.config).read_text())
        result = {'ok': True, 'upload_proxy': cfg.get('math_rendering', {}).get('upload_proxy'), 'saved': False}
    else:
        result = configure(args.config, proxy=args.proxy, clear=args.clear)
    print(json.dumps(result, ensure_ascii=False))
