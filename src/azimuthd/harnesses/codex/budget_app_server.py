"""Budgeted use of the one native JSONL engine, with legacy wire defaults.

Core session workers own their own domain and use the unbudgeted engine. The
retained standalone/review clients retain their existing admission and protocol
identity, without another copy of the JSONL/process implementation.
"""
from azimuthd.harnesses.codex.app_server import *
from azimuthd.harnesses.codex.app_server import AsyncJsonlAppServer as _Engine, _stream_lines, decline_server_request as _base_decline_server_request
from azimuthd.core.runtime.sessions.budget_domain import BudgetMixin

__version__ = "0.6.1"

async def decline_server_request(method: str, params: Mapping[str, Any]) -> JsonObject | None:
    return await _base_decline_server_request(
        method, params, allowed_servers={"qq_agent_session", "playwright"}
    )

class AsyncJsonlAppServer(BudgetMixin, _Engine):
    def __init__(self, *args, server_request_handler=decline_server_request, client_info=None, **kwargs):
        kwargs.setdefault("pidfd_open_fn",lambda *a,**k:pidfd_open(*a,**k))
        kwargs.setdefault("pidfd_send_signal_fn",lambda *a,**k:pidfd_send_signal(*a,**k))
        super().__init__(*args, server_request_handler=server_request_handler,
            client_info=client_info or {"name": "ali_qq_agent_controller", "title": "Ali QQ Agent Controller", "version": "0.6.1"}, **kwargs)
