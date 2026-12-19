"""One policy reader per presentation consumer, retaining its last-good state."""
from azimuthd.core.policy.routes.live_policy import policy_from_config


class ActivitySettings:
    def __init__(self, config=None, *, boundary, platform, targets=None):
        config = {**(config or {}), '_policy_boundary': boundary, '_policy_platforms': (platform,)}
        if targets is not None:
            config['_policy_targets'] = [f'{platform}:{key}' for key in targets]
        self.policy = policy_from_config(config)
        self.platform = platform

    def set_targets(self, targets):
        if self.policy and self.policy.receipt_dir and targets is not None:
            from azimuthd.core.policy.routes.document_consumption import register_consumer
            register_consumer(self.policy.receipt_dir, self.policy.document,
                              boundary=self.policy.boundary, generation=self.policy.code_generation,
                              platforms=(self.platform,), targets=[f'{self.platform}:{key}' for key in targets])

    def values(self, target):
        return self.policy.behavior(target) if self.policy else {}
