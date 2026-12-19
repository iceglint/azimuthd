"""Budget-aware JSONL engine resolved through the Harness runtime port."""
from azimuthd.core.edge.ports.harness_registry import budgeted_rpc


def __getattr__(name):
    if name in {'AsyncJsonlAppServer', 'AppServerError', 'AppServerResponseError', 'decline_server_request'}:
        return getattr(budgeted_rpc(), name)
    raise AttributeError(name)
