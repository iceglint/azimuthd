"""The web capability follows the current turn, not a native process."""
from contextvars import ContextVar
from typing import Protocol

from azimuthd.core.authority.grants.managed_identity import issued_origin, make_lease


class WebAuthorizer(Protocol):
    def require(self, capability: str, *, phase: str) -> None: ...


current_web_authorizer: ContextVar[WebAuthorizer | None] = ContextVar('web_authorizer', default=None)


class TurnWebAuthorizer:
    def __init__(self, store, policy, session_id, turn_id):
        self.store, self.policy = store, policy
        self.session_id, self.turn_id = session_id, turn_id

    def require(self, capability, *, phase):
        if capability != 'web.search' or phase not in {'discover', 'invoke'}:
            raise PermissionError('task_capability_denied')
        row = self.store.db.execute(
            "SELECT l.token FROM leases l JOIN turns t ON t.turn_id=l.task_id AND t.session_id=l.session_id "
            "WHERE l.session_id=? AND l.task_id=? AND l.active=1 AND t.state='running' ORDER BY l.rowid DESC LIMIT 1",
            (self.session_id, self.turn_id)).fetchone()
        if not row:
            raise PermissionError('task_capability_denied')
        ctx = self.store.lease(row[0])
        session = self.store.session(self.session_id)
        from azimuthd.core.authority.task_authority import grant_for
        grant = grant_for(self.store, session, turn_id=self.turn_id, context=ctx)
        if not grant.allows(capability):
            raise PermissionError('task_capability_denied')
        if not grant.managed_origin:
            return
        if self.policy is None:
            raise PermissionError('task_capability_denied')
        minted = issued_origin(self.store, session, self.turn_id)
        fresh = make_lease(self.store, session, self.turn_id)
        if minted is None or capability not in fresh.capabilities:
            raise PermissionError('task_capability_denied')
        self.policy.require(minted, capability, target=session.target, readonly=True)
