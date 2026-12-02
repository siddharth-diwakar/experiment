"""Attempt-scoped upload and atomic publication against PostgreSQL and local storage."""

import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from experiment_runner import api as api_module
from experiment_runner.models import Artifact, Attempt, Job, JobResult
from experiment_runner.reconciler import reconcile_once
from test_api_submissions import BODY, client_for, database_url
from test_scheduling import _workers
from test_worker_protocol import METRICS


def _running_job(client, headers):
    submitted = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "artifact-test"})
    assert submitted.status_code == 201
    claim = client.post(
        "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers
    )
    assert claim.status_code == 200
    assignment = claim.json()
    started = client.post(
        f"/internal/v1/attempts/{assignment['attempt_id']}/started",
        json={"fence": 1, "container_id": "a" * 64}, headers=headers,
    )
    assert started.status_code == 200
    return submitted.json()["id"], assignment


def _put(client, assignment, headers, name, content, *, digest=None):
    digest = digest or hashlib.sha256(content).hexdigest()
    return client.put(
        f"/internal/v1/attempts/{assignment['attempt_id']}/artifacts/{name}",
        content=content,
        headers={**headers, "X-Attempt-Fence": str(assignment["fence"]), "X-Content-SHA256": digest},
    )


def _metrics_bytes():
    return json.dumps(METRICS, sort_keys=True, separators=(",", ":")).encode()


def test_upload_replay_conflict_and_worker_scope(database_url, tmp_path):
    headers = _workers(database_url, 2)
    root = tmp_path / "artifacts"
    with client_for(database_url, artifact_root=root) as client:
        _, assignment = _running_job(client, headers[0])
        content = _metrics_bytes()
        digest = hashlib.sha256(content).hexdigest()
        first = _put(client, assignment, headers[0], "metrics.json", content)
        assert first.status_code == 200, first.text
        assert first.json()["state"] == "STAGED"
        assert first.json()["sha256"] == digest
        assert _put(client, assignment, headers[0], "metrics.json", content).status_code == 200
        changed = _put(client, assignment, headers[0], "metrics.json", content + b" ")
        assert changed.status_code == 409
        assert changed.json()["code"] == "ARTIFACT_CONFLICT"
        checksum = _put(client, assignment, headers[0], "values.csv", b"value\n1\n", digest="0" * 64)
        assert checksum.status_code == 422
        assert checksum.json()["code"] == "CHECKSUM_MISMATCH"
        assert _put(client, assignment, headers[0], "unknown.txt", b"x").status_code == 422
        assert _put(client, assignment, headers[1], "values.csv", b"x").status_code == 404
        assert _put(client, assignment, {}, "values.csv", b"x").status_code == 401

    engine = create_engine(database_url)
    with Session(engine) as session:
        artifacts = session.scalars(select(Artifact)).all()
        assert len(artifacts) == 1
        assert artifacts[0].sha256 == digest
        assert (root / artifacts[0].storage_key).read_bytes() == content
    engine.dispose()


def test_incomplete_result_cannot_publish_and_replay_is_idempotent(database_url, tmp_path):
    headers = _workers(database_url, 1)[0]
    root = tmp_path / "artifacts"
    with client_for(database_url, artifact_root=root) as client:
        job_id, assignment = _running_job(client, headers)
        url = f"/internal/v1/attempts/{assignment['attempt_id']}/complete"
        completion = {"fence": 1, "outcome": "SUCCEEDED", "metrics": METRICS, "exit_code": 0}
        missing = client.post(url, json=completion, headers=headers)
        assert missing.status_code == 422
        assert missing.json()["code"] == "INVALID_RESULT"

        content = _metrics_bytes()
        digest = hashlib.sha256(content).hexdigest()
        assert _put(client, assignment, headers, "metrics.json", content).status_code == 200
        incomplete = client.post(
            url, json={**completion, "artifacts": {"metrics.json": digest, "values.csv": "b" * 64}},
            headers=headers,
        )
        assert incomplete.status_code == 422
        assert incomplete.json()["code"] == "INCOMPLETE_ARTIFACTS"
        mismatched = client.post(
            url, json={**completion, "artifacts": {"metrics.json": "c" * 64}}, headers=headers
        )
        assert mismatched.status_code == 409
        assert mismatched.json()["code"] == "ARTIFACT_CONFLICT"
        changed_metrics = {**METRICS, "metrics": {**METRICS["metrics"], "mean": 1.0}}
        inconsistent = client.post(
            url,
            json={**completion, "metrics": changed_metrics, "artifacts": {"metrics.json": digest}},
            headers=headers,
        )
        assert inconsistent.status_code == 422
        assert inconsistent.json()["code"] == "INVALID_RESULT"
        assert client.get(f"/v1/jobs/{job_id}").json()["status"] == "RUNNING"

        complete = {**completion, "artifacts": {"metrics.json": digest}}
        published = client.post(url, json=complete, headers=headers)
        assert published.status_code == 200, published.text
        detail = client.get(f"/v1/jobs/{job_id}").json()
        assert detail["result"] == METRICS
        assert len(detail["artifacts"]) == 1
        assert {key: detail["artifacts"][0][key] for key in ("name", "sha256", "size_bytes", "state")} == {
            "name": "metrics.json", "sha256": digest, "size_bytes": len(content), "state": "COMMITTED",
        }
        engine = create_engine(database_url)
        with Session(engine) as session, session.begin():
            session.get(Attempt, uuid.UUID(assignment["attempt_id"])).lease_expires_at = (
                datetime.now(timezone.utc) - timedelta(seconds=1)
            )
        assert client.post(url, json=complete, headers=headers).status_code == 200
        different = client.post(url, json={**complete, "exit_code": 1}, headers=headers)
        assert different.status_code == 409
        assert different.json()["code"] == "COMPLETION_CONFLICT"
        engine.dispose()

    engine = create_engine(database_url)
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(JobResult)) == 1
        assert session.scalar(select(Artifact)).state == "COMMITTED"
    engine.dispose()


def test_missing_staged_bytes_block_commit_and_can_be_restaged(database_url, tmp_path):
    headers = _workers(database_url, 1)[0]
    root = tmp_path / "artifacts"
    with client_for(database_url, artifact_root=root) as client:
        job_id, assignment = _running_job(client, headers)
        content = _metrics_bytes()
        digest = hashlib.sha256(content).hexdigest()
        assert _put(client, assignment, headers, "metrics.json", content).status_code == 200
        engine = create_engine(database_url)
        with Session(engine) as session:
            key = session.scalar(select(Artifact)).storage_key
        (root / key).unlink()
        body = {"fence": 1, "outcome": "SUCCEEDED", "metrics": METRICS, "artifacts": {"metrics.json": digest}, "exit_code": 0}
        missing = client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/complete", json=body, headers=headers
        )
        assert missing.status_code == 409
        assert missing.json()["code"] == "ARTIFACT_MISSING"
        with Session(engine) as session:
            assert session.scalar(select(Artifact)).state == "STAGED"
            assert session.get(Job, uuid.UUID(job_id)).status == "RUNNING"
        assert _put(client, assignment, headers, "metrics.json", content).status_code == 200
        assert client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/complete", json=body, headers=headers
        ).status_code == 200
        engine.dispose()


def test_expired_attempt_cannot_stage_or_publish(database_url, tmp_path):
    headers = _workers(database_url, 1)[0]
    engine = create_engine(database_url)
    with client_for(database_url, artifact_root=tmp_path / "artifacts") as client:
        job_id, assignment = _running_job(client, headers)
        with Session(engine) as session, session.begin():
            session.get(Attempt, uuid.UUID(assignment["attempt_id"])).lease_expires_at = (
                datetime.now(timezone.utc) - timedelta(seconds=1)
            )
        rejected = _put(client, assignment, headers, "metrics.json", _metrics_bytes())
        assert rejected.status_code == 409
        assert rejected.json()["code"] == "LEASE_EXPIRED"
        assert reconcile_once(engine) == 1
        stale = _put(client, assignment, headers, "metrics.json", _metrics_bytes())
        assert stale.status_code == 409
        assert stale.json()["code"] == "STALE_ATTEMPT"
        detail = client.get(f"/v1/jobs/{job_id}").json()
        assert detail["result"] is None
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Artifact)) == 0
        assert session.scalar(select(func.count()).select_from(JobResult)) == 0
    engine.dispose()


def test_lease_loss_during_upload_leaves_no_staged_record(database_url, tmp_path, monkeypatch):
    headers = _workers(database_url, 1)[0]
    engine = create_engine(database_url)
    original_publish = api_module.publish_file
    attempt_id = None

    def expire_after_writing(root, temporary, assigned_attempt_id, sha256):
        key = original_publish(root, temporary, assigned_attempt_id, sha256)
        with Session(engine) as session, session.begin():
            session.get(Attempt, assigned_attempt_id).lease_expires_at = (
                datetime.now(timezone.utc) - timedelta(seconds=1)
            )
        return key

    with client_for(database_url, artifact_root=tmp_path / "artifacts") as client:
        _, assignment = _running_job(client, headers)
        attempt_id = assignment["attempt_id"]
        monkeypatch.setattr(api_module, "publish_file", expire_after_writing)
        response = _put(client, assignment, headers, "metrics.json", _metrics_bytes())
        assert response.status_code == 409
        assert response.json()["code"] == "LEASE_EXPIRED"
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Artifact)) == 0
        assert session.get(Attempt, uuid.UUID(attempt_id)).status == "ACTIVE"
    engine.dispose()


def test_old_staged_output_cannot_replace_recovery_result(database_url, tmp_path):
    headers = _workers(database_url, 2)
    engine = create_engine(database_url)
    root = tmp_path / "artifacts"
    with client_for(database_url, artifact_root=root) as client:
        job_id, first = _running_job(client, headers[0])
        content = _metrics_bytes()
        digest = hashlib.sha256(content).hexdigest()
        assert _put(client, first, headers[0], "metrics.json", content).status_code == 200
    with Session(engine) as session, session.begin():
        session.get(Attempt, uuid.UUID(first["attempt_id"])).lease_expires_at = (
            datetime.now(timezone.utc) - timedelta(seconds=1)
        )
    assert reconcile_once(engine) == 1
    with Session(engine) as session, session.begin():
        session.get(Job, uuid.UUID(job_id)).ready_at = datetime.now(timezone.utc) - timedelta(seconds=1)

    with client_for(database_url, artifact_root=root) as client:
        claim = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers[1]
        )
        assert claim.status_code == 200
        second = claim.json()
        assert second["fence"] == 2
        assert client.post(
            f"/internal/v1/attempts/{second['attempt_id']}/started",
            json={"fence": 2, "container_id": "b" * 64}, headers=headers[1],
        ).status_code == 200
        assert _put(client, second, headers[1], "metrics.json", content).status_code == 200
        second_completion = {
            "fence": 2, "outcome": "SUCCEEDED", "metrics": METRICS,
            "artifacts": {"metrics.json": digest}, "exit_code": 0,
        }
        assert client.post(
            f"/internal/v1/attempts/{second['attempt_id']}/complete",
            json=second_completion, headers=headers[1],
        ).status_code == 200
        stale = client.post(
            f"/internal/v1/attempts/{first['attempt_id']}/complete",
            json={**second_completion, "fence": 1}, headers=headers[0],
        )
        assert stale.status_code == 409
        assert stale.json()["code"] == "STALE_ATTEMPT"
    with Session(engine) as session:
        result = session.get(JobResult, uuid.UUID(job_id))
        assert result.attempt_id == uuid.UUID(second["attempt_id"])
        states = {str(artifact.attempt_id): artifact.state for artifact in session.scalars(select(Artifact))}
        assert states == {first["attempt_id"]: "STAGED", second["attempt_id"]: "COMMITTED"}
    engine.dispose()
