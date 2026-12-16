import json
import os
import time
from typing import Dict, Any, Optional, Set
from pydantic import BaseModel, Field

class SessionIdentity(BaseModel):
    session_id: str
    principal_id: str
    role: str = "engineer"
    allowed_workspaces: Set[str] = Field(default_factory=set)
    expires_at: float
    is_active: bool = True

    def is_expired(self) -> bool:
        return time.time() > self.expires_at

    def can_access_workspace(self, workspace_id: str) -> bool:
        if not self.is_active or self.is_expired():
            return False
        # Wildcard or exact workspace check
        return "*" in self.allowed_workspaces or workspace_id in self.allowed_workspaces

class VetaSessionService:
    """
    Session verification and principal resolution service.
    Validates session tokens, resolves principals, and enforces workspace ACLs.
    """
    def __init__(self):
        self._sessions: Dict[str, SessionIdentity] = {}
        if os.getenv("VETA_ENGINE_DEMO_SESSIONS") == "1":
            self._seed_default_sessions()
        self._seed_env_sessions()

    def _seed_env_sessions(self):
        raw = os.getenv("VETA_ENGINE_SESSIONS")
        if not raw:
            return
        for session in json.loads(raw):
            self.register_session(
                token=session["token"],
                principal_id=session["principal_id"],
                role=session["role"],
                allowed_workspaces=set(session["allowed_workspaces"]),
                expires_at=session["expires_at"],
            )

    def _seed_default_sessions(self):
        # Principal canonical identity: Aayan (lead engineer / root)
        now = time.time()
        far_future = now + 86400 * 365 # 1 year
        past = now - 3600 # Expired 1 hour ago

        # Canonical active sessions
        self.register_session(
            token="sess-aayan-01",
            principal_id="aayan",
            role="lead_engineer",
            allowed_workspaces={"ws-vetaos-2026", "ws-bridge-veta", "ws-vetaos-canonical", "default"},
            expires_at=far_future
        )
        self.register_session(
            token="sess-aayan-lead",
            principal_id="aayan",
            role="lead_engineer",
            allowed_workspaces={"ws-vetaos-2026", "ws-bridge-veta", "ws-vetaos-canonical", "default"},
            expires_at=far_future
        )
        self.register_session(
            token="sess-docker-test",
            principal_id="aayan",
            role="engineer",
            allowed_workspaces={"ws-bridge-veta", "ws-vetaos-2026"},
            expires_at=far_future
        )
        self.register_session(
            token="veta-sk-valid-token-12345",
            principal_id="aayan",
            role="architect",
            allowed_workspaces={"ws-vetaos-2026", "ws-restricted-alpha"},
            expires_at=far_future
        )

        # Expired session fixture
        self.register_session(
            token="sess-expired-token-999",
            principal_id="aayan-expired",
            role="engineer",
            allowed_workspaces={"*"},
            expires_at=past
        )

        # Restricted workspace session (only allowed ws-restricted-alpha, not ws-forbidden)
        self.register_session(
            token="sess-restricted-worker",
            principal_id="worker-restricted",
            role="contributor",
            allowed_workspaces={"ws-restricted-alpha"},
            expires_at=far_future
        )

    def register_session(
        self,
        token: str,
        principal_id: str,
        role: str,
        allowed_workspaces: Set[str],
        expires_at: float,
        is_active: bool = True
    ) -> SessionIdentity:
        identity = SessionIdentity(
            session_id=token,
            principal_id=principal_id,
            role=role,
            allowed_workspaces=allowed_workspaces,
            expires_at=expires_at,
            is_active=is_active
        )
        self._sessions[token] = identity
        return identity

    def verify_token(self, token: str) -> Optional[SessionIdentity]:
        identity = self._sessions.get(token)
        if not identity:
            return None
        return identity
