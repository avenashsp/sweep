"""SSO-header authentication and role checks.

Deployment: the UI listens on 127.0.0.1 behind a reverse proxy on the EC2 host (nginx + oauth2-proxy, or an ALB with OIDC)
that performs the SSO login and forwards the identity as headers. The UI trusts those headers ONLY because it is
not reachable except through the proxy (default bind 127.0.0.1).

Roles:  viewer (read everything) < operator (run steps, promote to silver / gold_backup, FE, models, stop jobs)
        < admin (anything that touches gold; also needs a typed confirmation).
"""
import os
from dataclasses import dataclass

ROLE_ORDER = {"viewer": 0, "operator": 1, "admin": 2}
ID_HEADERS = ("x-auth-request-email", "x-forwarded-email", "x-amzn-oidc-identity", "x-forwarded-user")
GROUP_HEADERS = ("x-auth-request-groups", "x-forwarded-groups")


@dataclass(frozen=True)
class User:
    name: str
    role: str

    def can(self, need):
        return ROLE_ORDER[self.role] >= ROLE_ORDER[need]


def _csv(name):
    return {x.strip().lower() for x in os.environ.get(name, "").split(",") if x.strip()}


def role_for(identity, groups):
    ident = identity.lower()
    grp = {g.strip().lower() for g in groups.replace(";", ",").split(",") if g.strip()}
    if ident in _csv("SWEEP_UI_ADMIN_USERS") or grp & _csv("SWEEP_UI_ADMIN_GROUPS"):
        return "admin"
    if ident in _csv("SWEEP_UI_OPERATOR_USERS") or grp & _csv("SWEEP_UI_OPERATOR_GROUPS"):
        return "operator"
    return "viewer"


def auth_mode():
    return os.environ.get("SWEEP_UI_AUTH_MODE", "header").lower()


def identify(headers):
    """Returns a User or None (-> HTTP 401). `headers` is a case-insensitive mapping."""
    if auth_mode() == "dev":   # local development only: SWEEP_UI_AUTH_MODE=dev SWEEP_UI_DEV_ROLE=admin
        role = os.environ.get("SWEEP_UI_DEV_ROLE", "admin").lower()
        return User(os.environ.get("SWEEP_UI_DEV_USER", "dev@localhost"), role if role in ROLE_ORDER else "viewer")
    ident = next((headers.get(h) for h in ID_HEADERS if headers.get(h)), None)
    if not ident:
        return None
    groups = next((headers.get(h) for h in GROUP_HEADERS if headers.get(h)), "")
    return User(ident, role_for(ident, groups))
