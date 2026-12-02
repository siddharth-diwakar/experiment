"""GitHub OAuth state, invited identities, browser cookies, and CSRF enforcement."""

import hashlib
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from experiment_runner.api import create_app
from experiment_runner.human_auth import CSRF_COOKIE, SESSION_COOKIE, invite_user
from experiment_runner.models import BrowserSession, User
from experiment_runner.retention import cleanup_once
from experiment_runner.settings import Settings
from test_api_submissions import BODY, database_url


def _app(database_url, github_id=501, public_base_url="http://localhost:8000"):
    app = create_app(Settings(
        database_url=database_url, public_base_url=public_base_url,
        github_client_id="test-client", github_client_secret="test-secret",
        oauth_state_secret="test-state-secret-with-at-least-32-chars",
    ))
    app.state.github_oauth.fetch_access_token = AsyncMock(return_value={"access_token": "stub-github-token"})
    app.state.github_oauth.get = AsyncMock(return_value=httpx.Response(
        200, json={"id": github_id}, request=httpx.Request("GET", "https://api.github.com/user")
    ))
    return app


def _start_login(client, public_base_url="http://localhost:8000"):
    response = client.get("/auth/github/login", follow_redirects=False)
    assert response.status_code == 302
    url = urlsplit(response.headers["location"])
    assert (url.scheme, url.netloc, url.path) == ("https", "github.com", "/login/oauth/authorize")
    query = parse_qs(url.query)
    assert query["redirect_uri"] == [public_base_url + "/auth/github/callback"]
    assert query["code_challenge_method"] == ["S256"]
    assert "code_challenge" in query
    return query["state"][0]


def test_oauth_state_invite_and_csrf_protect_browser_mutations(database_url, tmp_path):
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        invite_user(session, "demo", 501, "Browser user", "contributor")
    app = _app(database_url)
    with TestClient(app) as client:
        state = _start_login(client)
        invalid = client.get("/auth/github/callback?code=stub&state=wrong", follow_redirects=False)
        assert invalid.status_code == 401
        assert invalid.json()["code"] == "GITHUB_LOGIN_FAILED"
        assert app.state.github_oauth.fetch_access_token.await_count == 0
        callback = client.get(f"/auth/github/callback?code=stub&state={state}", follow_redirects=False)
        assert callback.status_code == 303
        assert callback.headers["location"] == "/v1/me"
        assert "httponly" in callback.headers.get_list("set-cookie")[0].lower()
        assert client.cookies.get(SESSION_COOKIE)
        csrf = client.cookies.get(CSRF_COOKIE)
        assert csrf
        assert client.get("/v1/me").json()["display_name"] == "Browser user"
        assert client.get("/v1/me", headers={"Authorization": "Bearer invalid"}).status_code == 401
        assert client.get(f"/auth/github/callback?code=stub&state={state}", follow_redirects=False).status_code == 401

        no_csrf = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "browser-one"})
        assert no_csrf.status_code == 403
        wrong_csrf = client.post(
            "/v1/jobs", json=BODY, headers={"Idempotency-Key": "browser-one", "X-CSRF-Token": "x" * 43},
        )
        assert wrong_csrf.status_code == 403
        submitted = client.post(
            "/v1/jobs", json=BODY, headers={"Idempotency-Key": "browser-one", "X-CSRF-Token": csrf},
        )
        assert submitted.status_code == 201, submitted.text
        job_id = submitted.json()["id"]
        assert client.post(f"/v1/jobs/{job_id}/cancel").status_code == 403
        assert client.post(f"/v1/jobs/{job_id}/cancel", headers={"X-CSRF-Token": csrf}).status_code == 200
        assert client.post("/auth/logout").status_code == 403
        assert client.post("/auth/logout", headers={"X-CSRF-Token": csrf}).status_code == 204
        assert client.get("/v1/me").status_code == 401
    with Session(engine) as session:
        record = session.scalar(select(BrowserSession))
        assert record.revoked_at is not None
        assert record.session_hash == hashlib.sha256(callback.cookies.get(SESSION_COOKIE).encode()).hexdigest()
        assert record.csrf_hash == hashlib.sha256(csrf.encode()).hexdigest()
    assert cleanup_once(engine, tmp_path / "artifacts")["purged_browser_sessions"] == 1
    engine.dispose()


def test_uninvited_and_disabled_github_id_cannot_create_session(database_url):
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        disabled = invite_user(session, "demo", 502, "Disabled", "contributor")
        disabled.enabled = False
    for github_id in (502, 999):
        app = _app(database_url, github_id)
        with TestClient(app) as client:
            state = _start_login(client)
            denied = client.get(f"/auth/github/callback?code=stub&state={state}", follow_redirects=False)
            assert denied.status_code == 403
            assert denied.json()["code"] == "USER_NOT_INVITED"
            assert client.cookies.get(SESSION_COOKIE) is None
    with Session(engine) as session:
        assert session.scalars(select(BrowserSession)).all() == []
    engine.dispose()


def test_expired_or_disabled_browser_session_loses_access(database_url):
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        invite_user(session, "demo", 501, "Browser user", "contributor")
    app = _app(database_url)
    with TestClient(app) as client:
        state = _start_login(client)
        assert client.get(f"/auth/github/callback?code=stub&state={state}", follow_redirects=False).status_code == 303
        with Session(engine) as session, session.begin():
            record = session.scalar(select(BrowserSession))
            record.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        assert client.get("/v1/me").status_code == 401
        state = _start_login(client)
        assert client.get(f"/auth/github/callback?code=stub&state={state}", follow_redirects=False).status_code == 303
        with Session(engine) as session, session.begin():
            session.scalar(select(User).where(User.github_numeric_id == 501)).enabled = False
        assert client.get("/v1/me").status_code == 401
    engine.dispose()


def test_oauth_requires_complete_secure_configuration():
    with pytest.raises(RuntimeError, match="requires"):
        Settings(database_url="unused", github_client_id="incomplete")
    with pytest.raises(RuntimeError, match="HTTPS"):
        Settings(
            database_url="unused", public_base_url="http://example.com",
            github_client_id="id", github_client_secret="secret", oauth_state_secret="x" * 32,
        )
    with pytest.raises(RuntimeError, match="at least 32"):
        Settings(
            database_url="unused", public_base_url="https://example.com",
            github_client_id="id", github_client_secret="secret", oauth_state_secret="short",
        )


def test_https_login_sets_secure_session_and_csrf_cookies(database_url):
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        invite_user(session, "demo", 501, "Browser user", "contributor")
    public_url = "https://runner.example.com"
    app = _app(database_url, public_base_url=public_url)
    with TestClient(app, base_url=public_url) as client:
        state = _start_login(client, public_url)
        callback = client.get(f"/auth/github/callback?code=stub&state={state}", follow_redirects=False)
        assert callback.status_code == 303
        cookies = callback.headers.get_list("set-cookie")
        assert all("secure" in cookie.lower() for cookie in cookies)
        assert client.get("/v1/me").status_code == 200
    engine.dispose()
