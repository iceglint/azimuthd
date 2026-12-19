"""Standalone container composition without managed daemon sidecars."""
from contextlib import closing

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.host.composition.configuration import open_store, session_bindings
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.host.composition.service import media_reader_from, providers_from_config


def serve(cfg):
    import uvicorn

    from azimuthd.core.edge.http.activity_auth import provision
    provision(cfg)
    with closing(open_store(cfg)) as store:
        bindings = session_bindings(cfg, store)
        try:
            providers = providers_from_config(cfg)
            for provider in providers.values():
                if hasattr(provider, 'route_table'):
                    provider.route_table = bindings.routes
            delivery = Delivery(store, providers, session_bindings=bindings, renderer_url=cfg.get("renderer_url"),
                                state_dir=cfg.get('state_dir'), max_attempts=cfg.get('outbox_max_attempts', 20))
            app = create_app(store, delivery, session_bindings=bindings, route_table=bindings.routes,
                             media_reader=media_reader_from(providers), service_config=cfg)
            uvicorn.run(app, host=cfg.get('host', '127.0.0.1'), port=cfg.get('port', 18184))
        finally:
            bindings.close()


def main():
    from azimuthd.core.host.lifecycle.cli import main as azimuthctl
    return azimuthctl(["serve"])


if __name__ == '__main__':
    main()
