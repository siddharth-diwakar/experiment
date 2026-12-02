"""Human API tokens, role boundaries, and credential revocation."""

import hashlib
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from experiment_runner.api import create_app
from experiment_runner.cli import main as cli_main
from experiment_runner.human_auth import invite_user, issue_token, revoke_token
from experiment_runner.models import User, UserApiToken, Workspace
from experiment_runner.settings import Settings
from test_api_submissions import BODY, database_url
from test_worker_protocol import worker_headers


def _client(url):
    return TestClient(create_app(Settings(database_url=url, demo_mode=False)))


def _invite_and_issue(session, github_id, role="contributor", workspace="demo"):
    user = invite_user(session, workspace, github_id, f"User {github_id}", role)
    token, raw = issue_token(session, github_id, "integration test", 30)
    return user, token, {"Authorization": f"Bearer {raw}"}


def test_invited_users_have_scoped_access_and_worker_tokens_are_distinct(database_url):
    engine = create_engine(database_url)
    with Session(engine, expire_on_commit=False) as session, session.begin():
        owner, _, owner_headers = _invite_and_issue(session, 101)
        _, _, colleague_headers = _invite_and_issue(session, 102)
        _, _, operator_headers = _invite_and_issue(session, 103, role="operator")
        other_workspace = Workspace(name="other")
        session.add(other_workspace)
        session.flush()
        _, _, outsider_headers = _invite_and_issue(session, 104, workspace="other")
    worker_auth = worker_headers(database_url)

    with _client(database_url) as client:
        assert client.get("/v1/me").status_code == 401
        assert client.get("/v1/me", headers=worker_auth).status_code == 401
        me = client.get("/v1/me", headers=owner_headers)
        assert me.status_code == 200
        assert me.json()["id"] == str(owner.id)
        assert me.json()["role"] == "contributor"
        assert client.get("/v1/workloads", headers=owner_headers).status_code == 200
        submitted = client.post(
            "/v1/jobs", json=BODY, headers={**owner_headers, "Idempotency-Key": "shared-key"},
        )
        assert submitted.status_code == 201, submitted.text
        job_id = submitted.json()["id"]
        assert client.get(f"/v1/jobs/{job_id}", headers=colleague_headers).json()["actions"] == ["clone"]
        assert client.post(f"/v1/jobs/{job_id}/cancel", headers=colleague_headers).status_code == 403
        assert client.get(f"/v1/jobs/{job_id}", headers=outsider_headers).status_code == 404
        assert client.get("/v1/jobs", headers=outsider_headers).json()["items"] == []
        assert client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=owner_headers,
        ).status_code == 403
        assert client.post(f"/v1/jobs/{job_id}/cancel", headers=operator_headers).status_code == 200
        own_key = client.post(
            "/v1/jobs", json=BODY, headers={**colleague_headers, "Idempotency-Key": "shared-key"},
        )
        assert own_key.status_code == 201
        assert own_key.json()["id"] != job_id
    engine.dispose()


def test_tokens_are_hashed_expire_revoke_and_follow_user_status(database_url):
    engine = create_engine(database_url)
    with Session(engine, expire_on_commit=False) as session, session.begin():
        user, token, headers = _invite_and_issue(session, 201)
        _, expired, expired_headers = _invite_and_issue(session, 202)
        expired.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        _, revoked, revoked_headers = _invite_and_issue(session, 203)
        revoke_token(session, revoked.id)
        _, disabled, disabled_headers = _invite_and_issue(session, 204)
        session.get(User, disabled.user_id).enabled = False
        assert token.token_hash == hashlib.sha256(headers["Authorization"].split(" ", 1)[1].encode()).hexdigest()
        assert headers["Authorization"].split(" ", 1)[1] not in token.token_hash

    with _client(database_url) as client:
        for invalid in (expired_headers, revoked_headers, disabled_headers, {"Authorization": "Bearer nonsense"}):
            assert client.get("/v1/me", headers=invalid).status_code == 401
        assert client.get("/v1/me", headers=headers).status_code == 200
    with Session(engine) as session, session.begin():
        revoke_token(session, token.id)
        assert revoke_token(session, token.id).revoked_at is not None
    with _client(database_url) as client:
        assert client.get("/v1/me", headers=headers).status_code == 401
    with Session(engine) as session:
        assert session.scalar(select(UserApiToken).where(UserApiToken.user_id == user.id)).revoked_at is not None
    engine.dispose()


def test_demo_identity_cannot_receive_user_token(database_url):
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        with pytest.raises(ValueError, match="positive"):
            invite_user(session, "demo", 0, "fake", "contributor")
        with pytest.raises(ValueError, match="not found"):
            issue_token(session, 0, "demo", 1)
    engine.dispose()


def test_bad_bearer_does_not_fall_back_to_demo_identity(database_url):
    app = create_app(Settings(database_url=database_url, demo_mode=True))
    with TestClient(app, client=("127.0.0.1", 50000)) as client:
        assert client.get("/v1/me").status_code == 200
        response = client.get("/v1/me", headers={"Authorization": "Bearer invalid"})
        assert response.status_code == 401
        assert response.json()["code"] == "INVALID_USER_TOKEN"


def test_operator_cli_issues_and_revokes_token(database_url, monkeypatch, capsys):
    for arguments in (
        ["create-workspace", "--name", "cli-team"],
        ["invite-user", "--workspace", "cli-team", "--github-id", "301", "--name", "CLI user"],
        ["issue-token", "--github-id", "301", "--label", "smoke", "--days", "1"],
    ):
        monkeypatch.setattr("sys.argv", ["experiment_runner.cli", *arguments])
        cli_main()
        output = capsys.readouterr().out
    lines = output.splitlines()
    token_id = next(line.split(": ", 1)[1] for line in lines if line.startswith("user API token id:"))
    raw = next(line.split(": ", 1)[1] for line in lines if line.startswith("user API credential"))
    headers = {"Authorization": f"Bearer {raw}"}
    with _client(database_url) as client:
        assert client.get("/v1/me", headers=headers).json()["display_name"] == "CLI user"

    monkeypatch.setattr("sys.argv", ["experiment_runner.cli", "revoke-token", "--id", token_id])
    cli_main()
    capsys.readouterr()
    with _client(database_url) as client:
        assert client.get("/v1/me", headers=headers).status_code == 401
