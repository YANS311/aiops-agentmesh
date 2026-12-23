"""IdP-agnostic OIDC Authentication Adapter (JWT/JWKS, PKCE S256, Role Mapping, Revocation)."""

from __future__ import annotations

import base64
from dataclasses import dataclass
import hashlib
import hmac
import logging
import secrets
import time
from typing import Any, Protocol
from urllib.parse import urlencode

import httpx
import jwt
from jwt.algorithms import ECAlgorithm, RSAAlgorithm

from app.auth.rbac import Actor, Role

logger = logging.getLogger(__name__)


class TokenValidationError(PermissionError):
    """Raised when an OIDC JWT fails signature, claim, expiration, or revocation checks."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class AuthProvider(Protocol):
    """Pluggable authentication backend contract."""

    async def authenticate(self, token: str) -> Actor | None: ...


class StaticTokenAuthProvider:
    """Isolated dev/test static Bearer token provider (never used as silent OIDC fallback)."""

    def __init__(self, *, viewer_token: str, approver_token: str) -> None:
        self._viewer_token = viewer_token
        self._approver_token = approver_token

    async def authenticate(self, token: str) -> Actor | None:
        if hmac.compare_digest(token, self._approver_token):
            return Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER)
        if hmac.compare_digest(token, self._viewer_token):
            return Actor(actor_id="viewer-demo-01", role=Role.VIEWER)
        return None


def generate_pkce_pair() -> tuple[str, str]:
    """Generate RFC 7636 PKCE (code_verifier, S256 code_challenge)."""
    verifier = base64.urlsafe_b64encode(secrets.token_bytes(32)).rstrip(b"=").decode("ascii")
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def verify_pkce_challenge(code_verifier: str, code_challenge: str) -> bool:
    """Verify RFC 7636 S256 code_verifier against code_challenge in constant time."""
    if not code_verifier or not code_challenge:
        return False
    digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
    expected = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return hmac.compare_digest(expected, code_challenge)


def build_oidc_authorize_url(
    *,
    authorization_endpoint: str,
    client_id: str,
    redirect_uri: str,
    code_challenge: str,
    state: str,
    scope: str = "openid profile email",
) -> str:
    params = {
        "response_type": "code",
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "scope": scope,
        "state": state,
        "code_challenge": code_challenge,
        "code_challenge_method": "S256",
    }
    return f"{authorization_endpoint}?{urlencode(params)}"


def _extract_nested_claim(claims: dict[str, Any], path: str) -> Any:
    current: Any = claims
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


@dataclass(frozen=True)
class OIDCConfig:
    issuer: str
    audience: str
    jwks_uri: str = ""
    client_id: str = ""
    role_claim_paths: tuple[str, ...] = ("roles", "groups", "realm_access.roles")
    approver_roles: frozenset[str] = frozenset({"sre_approver", "SRE_APPROVER", "aiops-approver"})
    viewer_roles: frozenset[str] = frozenset({"viewer", "VIEWER", "aiops-viewer"})
    allowed_algorithms: tuple[str, ...] = ("RS256", "RS384", "RS512", "ES256")
    jwks_cache_ttl_seconds: float = 300.0
    http_timeout_seconds: float = 5.0


class OIDCAuthProvider:
    """Standards-compliant OIDC JWT authenticator with JWKS caching, role mapping, and JTI revocation."""

    def __init__(
        self,
        config: OIDCConfig,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._jwks_by_kid: dict[str, Any] = {}
        self._jwks_expires_at: float = 0.0
        self._resolved_jwks_uri: str = config.jwks_uri.strip()
        self._revoked_jtis: dict[str, float] = {}

    def revoke_jti(self, jti: str, *, ttl_seconds: float = 3600.0) -> None:
        if jti.strip():
            self._revoked_jtis[jti.strip()] = time.monotonic() + max(1.0, ttl_seconds)

    def is_revoked(self, jti: str | None) -> bool:
        if not jti:
            return False
        exp = self._revoked_jtis.get(jti)
        if exp is None:
            return False
        if time.monotonic() > exp:
            self._revoked_jtis.pop(jti, None)
            return False
        return True

    async def _fetch_jwks(self, *, force: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        if not force and self._jwks_by_kid and now < self._jwks_expires_at:
            return self._jwks_by_kid

        async with httpx.AsyncClient(
            timeout=self.config.http_timeout_seconds,
            transport=self._transport,
            follow_redirects=False,
        ) as client:
            if not self._resolved_jwks_uri:
                disc_url = f"{self.config.issuer.rstrip('/')}/.well-known/openid-configuration"
                disc_resp = await client.get(disc_url)
                if disc_resp.status_code != 200:
                    raise TokenValidationError(
                        "OIDC_DISCOVERY_FAILED",
                        f"OIDC discovery endpoint returned HTTP {disc_resp.status_code}.",
                    )
                self._resolved_jwks_uri = str(disc_resp.json().get("jwks_uri") or "").strip()
                if not self._resolved_jwks_uri:
                    raise TokenValidationError(
                        "OIDC_DISCOVERY_FAILED",
                        "OIDC discovery response missing jwks_uri.",
                    )

            resp = await client.get(self._resolved_jwks_uri)
            if resp.status_code != 200:
                raise TokenValidationError(
                    "OIDC_JWKS_UNAVAILABLE",
                    f"OIDC JWKS endpoint returned HTTP {resp.status_code}.",
                )
            jwks_data = resp.json()

        keys: dict[str, Any] = {}
        for jwk in jwks_data.get("keys") or []:
            kid = str(jwk.get("kid") or "")
            kty = str(jwk.get("kty") or "").upper()
            if kty == "RSA":
                keys[kid] = RSAAlgorithm.from_jwk(jwk)
            elif kty == "EC":
                keys[kid] = ECAlgorithm.from_jwk(jwk)
        self._jwks_by_kid = keys
        self._jwks_expires_at = now + self.config.jwks_cache_ttl_seconds
        return self._jwks_by_kid

    def _map_role(self, claims: dict[str, Any]) -> Role | None:
        raw_roles: set[str] = set()
        for path in self.config.role_claim_paths:
            val = _extract_nested_claim(claims, path)
            if isinstance(val, list):
                raw_roles.update(str(item) for item in val)
            elif isinstance(val, str) and val.strip():
                raw_roles.add(val.strip())

        if raw_roles & self.config.approver_roles:
            return Role.SRE_APPROVER
        if raw_roles & self.config.viewer_roles:
            return Role.VIEWER
        return None

    async def authenticate(self, token: str) -> Actor | None:
        try:
            header = jwt.get_unverified_header(token)
        except jwt.PyJWTError as exc:
            raise TokenValidationError("OIDC_MALFORMED_TOKEN", f"Malformed JWT header: {exc}") from exc

        alg = str(header.get("alg") or "")
        if alg not in self.config.allowed_algorithms:
            raise TokenValidationError(
                "OIDC_UNSUPPORTED_ALG",
                f"JWT algorithm {alg!r} is not allowed (expected {self.config.allowed_algorithms}).",
            )

        kid = str(header.get("kid") or "")
        jwks = await self._fetch_jwks(force=False)
        key = jwks.get(kid)
        if key is None:
            # Key rotation fallback: refresh JWKS once
            jwks = await self._fetch_jwks(force=True)
            key = jwks.get(kid)
        if key is None:
            raise TokenValidationError("OIDC_UNKNOWN_KID", f"Unknown signing key kid={kid!r}.")

        try:
            claims = jwt.decode(
                token,
                key=key,
                algorithms=list(self.config.allowed_algorithms),
                audience=self.config.audience,
                issuer=self.config.issuer,
                options={"require": ["exp", "sub", "iss", "aud"]},
            )
        except jwt.ExpiredSignatureError as exc:
            raise TokenValidationError("OIDC_TOKEN_EXPIRED", "OIDC access token has expired.") from exc
        except jwt.InvalidIssuerError as exc:
            raise TokenValidationError("OIDC_INVALID_ISSUER", "OIDC token issuer mismatch.") from exc
        except jwt.InvalidAudienceError as exc:
            raise TokenValidationError("OIDC_INVALID_AUDIENCE", "OIDC token audience mismatch.") from exc
        except jwt.PyJWTError as exc:
            raise TokenValidationError("OIDC_INVALID_TOKEN", f"OIDC token verification failed: {exc}") from exc

        jti = str(claims.get("jti") or "").strip()
        if self.is_revoked(jti):
            raise TokenValidationError("OIDC_TOKEN_REVOKED", "OIDC token has been revoked.")

        role = self._map_role(claims)
        if role is None:
            raise TokenValidationError(
                "OIDC_ROLE_UNMAPPED",
                "Authenticated OIDC user has no authorized AIOps role mapping.",
            )

        actor_id = str(
            claims.get("preferred_username") or claims.get("email") or claims.get("sub")
        ).strip()
        raw_team = claims.get("team_id") or claims.get("tenant_id") or "default-sre-team"
        team_id = str(raw_team).strip()[:64] or "default-sre-team"
        return Actor(actor_id=actor_id, role=role, team_id=team_id)
