"""Read-only catalog preview/check; does not publish or report test incidents."""
import argparse
import json
from azimuthd.core.host.lifecycle.infrastructure.context import snapshot, render


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--catalog')
    parser.add_argument('--state')
    parser.add_argument('--audience', choices=['public', 'private', 'unknown'], default='private')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args()
    pack = snapshot(audience=args.audience, catalog_path=args.catalog, state_path=args.state)
    print(json.dumps(pack, ensure_ascii=False, indent=2) if args.json else render(pack))
    return 1 if pack['issues'] else 0


if __name__ == '__main__':
    raise SystemExit(main())
