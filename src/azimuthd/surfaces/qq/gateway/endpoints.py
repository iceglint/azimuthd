"""Portable local defaults for QQ gateway and OneBot listeners.

Explicit provider or group settings take precedence over deployment environment.
The gateway is the durable inbox/outbox HTTP transport; the OneBot URL is the
native action endpoint. They need not run on the same machine.
"""
from azimuthd.tools.process.environment import env_value
import os


def gateway_url():
    return env_value("AZIMUTH_QQ_GATEWAY_URL") or "http://127.0.0.1:9088"


def onebot_http_url():
    return env_value("AZIMUTH_ONEBOT_HTTP_URL") or "http://127.0.0.1:3000"


def onebot_ws_url():
    return env_value("AZIMUTH_ONEBOT_WS_URL") or "ws://127.0.0.1:3001/"
