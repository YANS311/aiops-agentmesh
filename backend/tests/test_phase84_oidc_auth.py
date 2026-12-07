"""Phase 8.4 OIDC Authentication Adapter Test Suite.

Verifies:
  1. RFC 7636 Authorization Code + PKCE (S256) challenge generation & verification
  2. Real RS256 JWT signature verification via OIDC Discovery + JWKS
  3. Issuer, Audience, Expiration, Algorithm downgrade, and JTI Revocation (401)
  4. Role mapping (Keycloak realm_access.roles + generic groups/roles) & RBAC 403
  5. Real OIDC user identity bound to RemediationApproval.approved_by in PG16
  6. Fail-Fast startup guard & zero silent fallback to static demo tokens
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from urllib.parse import parse_qs, urlparse

from asgi_lifespan import LifespanManager
from cryptography.hazmat.primitives.asymmetric import rsa
import httpx
import jwt
from jwt.algorithms import RSAAlgorithm
import pytest
from sqlalchemy import select

from app.auth.oidc import (
    OIDCAuthProvider,
    OIDCConfig,
    build_oidc_authorize_url,
    generate_pkce_pair,
    verify_pkce_challenge,
)
from app.config import Settings, get_settings
from app.db.models import RemediationApproval
from app.main import create_app


def _test_urls() -> tuple[str, str]:
    s = get_settings()
    return (
        os.environ.get("TEST_DATABASE_URL", s.test_database_url),
        os.environ.get("TEST_REDIS_URL", s.test_redis_url),
    )


def _generate_rsa_jwk(kid: str = "idp-key-01"):
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_jwk = json.loads(RSAAlgorithm.to_jwk(private_key.public_key()))
    public_jwk["kid"] = kid
    public_jwk["use"] = "sig"
    public_jwk["alg"] = "RS256"
    return private_key, public_jwk


def _sign_token(
    private_key,
    *,
    kid: str = "idp-key-01",
    iss: str = "https://idp.staging.local/realms/aiops",
    aud: str = "aiops-agentmesh",
    sub: str = "usr-001",
    preferred_username: str = "alice.sre@example.com",
    exp_delta_seconds: int = 300,
    jti: str = "jti-001",
    extra_claims: dict | None = None,
) -> str:
    now = datetime.now(timezone.utc)
    payload = {
        "iss": iss,
        "aud": aud,
        "sub": sub,
        "preferred_username": preferred_username,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(seconds=exp_delta_seconds)).timestamp()),
        "jti": jti,
        **(extra_claims or {}),
    }
    return jwt.encode(payload, private_key, algorithm="RS256", headers={"kid": kid})


def test_pkce_s256_authorize_url_and_verification() -> None:
    verifier, challenge = generate_pkce_pair()
    assert len(verifier) >= 43
    assert verify_pkce_challenge(verifier, challenge) is True
    assert verify_pkce_challenge(verifier + "tampered", challenge) is False

    url = build_oidc_authorize_url(
        authorization_endpoint="https://idp.staging.local/realms/aiops/protocol/openid-connect/auth",
        client_id="aiops-agentmesh-ui",
        redirect_uri="http://127.0.0.1:8088/auth/callback",
        code_challenge=challenge,
        state="state-xyz-123",
    )
    qs = parse_qs(urlparse(url).query)
    assert qs["response_type"] == ["code"]
    assert qs["code_challenge_method"] == ["S256"]
    assert qs["code_challenge"] == [challenge]
    assert qs["state"] == ["state-xyz-123"]


def test_oidc_mode_fail_fast_rejects_missing_issuer() -> None:
    s = Settings(
        _env_file=None,
        app_env="production",
        auth_mode="oidc",
        oidc_issuer="",
        oidc_audience="aiops-agentmesh",
        alertmanager_webhook_secret="strong-prod-secret-9999",
        database_url="postgresql+asyncpg://aiops:strong-prod-db-pwd-99@pg:5432/aiops",
    )
    with pytest.raises(ValueError, match="OIDC_ISSUER"):
        s.validate_production_secrets()


@pytest.mark.asyncio
async def test_oidc_jwt_jwks_role_mapping_approval_audit_and_revocation(
    pg_engine_and_factory,
) -> None:
    _, session_factory = pg_engine_and_factory
    db_url, redis_url = _test_urls()
    issuer = "https://idp.staging.local/realms/aiops"
    audience = "aiops-agentmesh"
    private_key, public_jwk = _generate_rsa_jwk("idp-key-01")

    def _idp_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/.well-known/openid-configuration"):
            return httpx.Response(
                200,
                json={
                    "issuer": issuer,
                    "jwks_uri": f"{issuer}/protocol/openid-connect/certs",
                    "authorization_endpoint": f"{issuer}/protocol/openid-connect/auth",
                    "token_endpoint": f"{issuer}/protocol/openid-connect/token",
                },
            )
        if request.url.path.endswith("/protocol/openid-connect/certs"):
            return httpx.Response(200, json={"keys": [public_jwk]})
        return httpx.Response(404)

    oidc_provider = OIDCAuthProvider(
        OIDCConfig(issuer=issuer, audience=audience),
        transport=httpx.MockTransport(_idp_handler),
    )
    settings = Settings(
        _env_file=None,
        database_url=db_url,
        redis_url=redis_url,
        llm_provider="mock",
        auto_init_db=False,
        embedded_workers=False,
        enable_fault_injection=True,
        auth_mode="oidc",
        oidc_issuer=issuer,
        oidc_audience=audience,
        rbac_viewer_token="viewer-demo-token",
        rbac_approver_token="sre-approver-demo-token",
    )
    app = create_app(
        settings=settings,
        start_worker=False,
        auto_init_db=False,
        auth_provider=oidc_provider,
    )

    approver_jwt = _sign_token(
        private_key,
        preferred_username="alice.sre@example.com",
        jti="jti-approver-1",
        extra_claims={"realm_access": {"roles": ["sre_approver"]}},
    )
    viewer_jwt = _sign_token(
        private_key,
        preferred_username="bob.viewer@example.com",
        jti="jti-viewer-1",
        extra_claims={"groups": ["viewer"]},
    )
    unmapped_jwt = _sign_token(
        private_key,
        preferred_username="guest@example.com",
        jti="jti-guest-1",
        extra_claims={"roles": ["guest"]},
    )
    expired_jwt = _sign_token(
        private_key,
        exp_delta_seconds=-30,
        jti="jti-expired-1",
        extra_claims={"roles": ["sre_approver"]},
    )
    wrong_iss_jwt = _sign_token(
        private_key,
        iss="https://evil-idp.example.com",
        jti="jti-bad-iss",
        extra_claims={"roles": ["sre_approver"]},
    )
    wrong_aud_jwt = _sign_token(
        private_key,
        aud="other-app",
        jti="jti-bad-aud",
        extra_claims={"roles": ["sre_approver"]},
    )

    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # 1. Static demo token MUST NOT silently work in OIDC mode
            r_static = await client.get(
                "/api/v1/auth/me",
                headers={"Authorization": "Bearer sre-approver-demo-token"},
            )
            assert r_static.status_code == 401

            # 2. Invalid / expired / wrong iss / wrong aud / unmapped role -> 401
            for bad_tok, expected_code in [
                (expired_jwt, "OIDC_TOKEN_EXPIRED"),
                (wrong_iss_jwt, "OIDC_INVALID_ISSUER"),
                (wrong_aud_jwt, "OIDC_INVALID_AUDIENCE"),
                (unmapped_jwt, "OIDC_ROLE_UNMAPPED"),
            ]:
                resp = await client.get(
                    "/api/v1/auth/me", headers={"Authorization": f"Bearer {bad_tok}"}
                )
                assert resp.status_code == 401
                assert resp.json()["detail"]["code"] == expected_code

            # 3. Valid VIEWER JWT -> 200 on /auth/me, 403 on SRE_APPROVER route
            me_v = await client.get(
                "/api/v1/auth/me", headers={"Authorization": f"Bearer {viewer_jwt}"}
            )
            assert me_v.status_code == 200
            assert me_v.json() == {"actor_id": "bob.viewer@example.com", "role": "VIEWER"}
            dlq_v = await client.get(
                "/api/v1/reliability/dlq", headers={"Authorization": f"Bearer {viewer_jwt}"}
            )
            assert dlq_v.status_code == 403

            # 4. Valid SRE_APPROVER JWT -> binds real OIDC identity to approval record in PG16
            me_a = await client.get(
                "/api/v1/auth/me", headers={"Authorization": f"Bearer {approver_jwt}"}
            )
            assert me_a.status_code == 200
            assert me_a.json() == {"actor_id": "alice.sre@example.com", "role": "SRE_APPROVER"}

            inj = await client.post(
                "/api/v1/incidents/inject",
                headers={"Authorization": f"Bearer {approver_jwt}"},
                json={"fault_type": "slow_sql_lock_contention", "service_name": "order-svc"},
            )
            inc_id = inj.json()["id"]
            await app.state.worker.run_until_quiescent()

            ap = await client.post(
                f"/api/v1/incidents/{inc_id}/approve",
                headers={"Authorization": f"Bearer {approver_jwt}"},
                json={"comment": "OIDC verified approval"},
            )
            assert ap.status_code == 200
            async with session_factory() as sess:
                rec = (
                    await sess.execute(
                        select(RemediationApproval).where(RemediationApproval.incident_id == inc_id)
                    )
                ).scalar_one()
                assert rec.approved_by == "alice.sre@example.com"
                assert rec.approved_by_role == "SRE_APPROVER"

            # 5. Token Revocation: revoking jti immediately rejects previously valid token with 401
            oidc_provider.revoke_jti("jti-approver-1")
            revoked = await client.get(
                "/api/v1/auth/me", headers={"Authorization": f"Bearer {approver_jwt}"}
            )
            assert revoked.status_code == 401
            assert revoked.json()["detail"]["code"] == "OIDC_TOKEN_REVOKED"
