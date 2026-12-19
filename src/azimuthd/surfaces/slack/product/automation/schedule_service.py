"""Generation-pinned Slack scheduler activation (no companion engine here)."""
import argparse
import json
from pathlib import Path
from azimuthd.core.host.lifecycle.daemon import load_config


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',type=Path,required=True)
    parser.add_argument('--runtime',type=Path,required=True)
    args=parser.parse_args()
    config=load_config(args.config)
    if config.get('unified_scheduler'):
        print(json.dumps({'admission':'owned_by_unified_scheduler'}))
        return
    from azimuthd.surfaces.slack.product.bootstrap import prepare
    prepare(args.runtime/'config.json')
    from azimuthd.surfaces.slack.product.automation.scheduled_tasks import tick
    print(json.dumps(tick(runtime=args.runtime,cron=True,config=config),ensure_ascii=False))


if __name__=='__main__':main()
