"""Recognize private isolated-review routes without building a prompt."""
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.edge.ports.paths import setting
from azimuthd.core.edge.ports.platform_registry import supports


REVIEW_CHANNEL = setting("CORTEX_REVIEW_CHANNEL", "")


def is_isolated_review(session, *, review_channel=REVIEW_CHANNEL):
    cfg = session.config
    return (supports(session.target.platform, 'isolated_review') and bool(session.target.thread)
            and configured_field_access(cfg) == 'private'
            and ((review_channel and session.target.channel == review_channel) or cfg.get('context_profile') == setting('CORTEX_REVIEW_CONTEXT_PROFILE', 'isolated_review')))
