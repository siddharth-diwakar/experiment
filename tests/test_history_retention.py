"""Attempt logs, event cursors, downloads, and retention against PostgreSQL."""

import hashlib
import os
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from experiment_runner import history
from experiment_runner.models import Artifact, Attempt, Job, JobEvent, LogChunk, SubmissionKey
from experiment_runner.reconciler import reconcile_once
from experiment_runner.retention import cleanup_once
from test_api_submissions import BODY, client_for, database_url
from test_artifact_publication import _metrics_bytes, _put, _running_job
from test_scheduling import _workers
from test_worker_protocol import METRICS


def _log(client, assignment, headers, sequence, stream, payload):
    return client.put(
        f"/internal/v1/attempts/{assignment['attempt_id']}/logs/{sequence}",
        content=payload,
        headers={
            **headers, "X-Attempt-Fence": str(assignment["fence"]),
            "X-Log-Stream": stream, "X-Content-SHA256": hashlib.sha256(payload).hexdigest(),
        },
    )


def test_log_replay_pagination_and_truncation_are_attempt_scoped(database_url, tmp_path, monkeypatch):
    monkeypatch.setattr(history, "MAX_ATTEMPT_LOG_BYTES", 32 * 1024)
    headers = _workers(database_url, 2)
    with client_for(database_url, artifact_root=tmp_path / "artifacts") as client:
        job_id, assignment = _running_job(client, headers[0])
        first = _log(client, assignment, headers[0], 1, "stdout", b"first line\n")
        assert first.status_code == 200, first.text
        assert _log(client, assignment, headers[0], 1, "stdout", b"first line\n").status_code == 200
        conflict = _log(client, assignment, headers[0], 1, "stderr", b"different\n")
        assert conflict.status_code == 409
        assert conflict.json()["code"] == "LOG_SEQUENCE_CONFLICT"
        gap = _log(client, assignment, headers[0], 3, "stdout", b"gap\n")
        assert gap.status_code == 409
        assert gap.json()["code"] == "LOG_SEQUENCE_GAP"
        assert _log(client, assignment, headers[1], 2, "stdout", b"foreign\n").status_code == 404
        assert _log(client, assignment, headers[0], 2, "stderr", b"error line\n").status_code == 200
        oversized = _log(client, assignment, headers[0], 3, "stdout", b"x" * (16 * 1024 + 1))
        assert oversized.status_code == 413
        page = client.get(f"/v1/jobs/{job_id}/logs", params={"attempt_id": assignment["attempt_id"], "limit": 1})
        assert page.status_code == 200
        assert page.json()["items"][0]["text"] == "first line\n"
        next_page = client.get(
            f"/v1/jobs/{job_id}/logs",
            params={"attempt_id": assignment["attempt_id"], "after": page.json()["next_cursor"], "limit": 1},
        )
        assert next_page.json()["items"][0]["stream"] == "stderr"
        assert next_page.json()["next_cursor"] is None

        # Fill the remaining allowance, then prove overflow is visible without failing the job.
        assert _log(client, assignment, headers[0], 3, "stdout", b"a" * (16 * 1024)).status_code == 200
        overflow = _log(client, assignment, headers[0], 4, "stdout", b"b" * (16 * 1024))
        assert overflow.status_code == 200
        assert overflow.json() == {"sequence": 4, "accepted": False, "truncated": True}
        assert client.get(f"/v1/jobs/{job_id}").json()["status"] == "RUNNING"
        attempts = client.get(f"/v1/jobs/{job_id}/attempts").json()["items"]
        assert attempts[0]["logs_truncated"] is True
        events = client.get(f"/v1/jobs/{job_id}/events", params={"limit": 2}).json()
        assert [item["type"] for item in events["items"]] == ["SUBMITTED", "CLAIMED"]
        later = client.get(f"/v1/jobs/{job_id}/events", params={"after": events["next_cursor"]}).json()
        assert "LOG_TRUNCATED" in [item["type"] for item in later["items"]]

    engine = create_engine(database_url)
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(LogChunk)) == 3
        assert session.scalar(select(func.count()).select_from(JobEvent).where(JobEvent.event_type == "LOG_TRUNCATED")) == 1
    engine.dispose()


def test_recovery_preserves_previous_attempt_logs(database_url, tmp_path):
    headers = _workers(database_url, 2)
    root = tmp_path / "artifacts"
    engine = create_engine(database_url)
    with client_for(database_url, artifact_root=root) as client:
        job_id, first = _running_job(client, headers[0])
        assert _log(client, first, headers[0], 1, "stdout", b"first attempt\n").status_code == 200
    with Session(engine) as session, session.begin():
        session.get(Attempt, uuid.UUID(first["attempt_id"])).lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    assert reconcile_once(engine) == 1
    with Session(engine) as session, session.begin():
        session.get(Job, uuid.UUID(job_id)).ready_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    with client_for(database_url, artifact_root=root) as client:
        claim = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers[1]
        )
        assert claim.status_code == 200
        second = claim.json()
        assert client.post(
            f"/internal/v1/attempts/{second['attempt_id']}/started",
            json={"fence": 2, "container_id": "b" * 64}, headers=headers[1],
        ).status_code == 200
        assert _log(client, second, headers[1], 1, "stderr", b"second attempt\n").status_code == 200
        assert client.get(
            f"/v1/jobs/{job_id}/logs", params={"attempt_id": first["attempt_id"]}
        ).json()["items"][0]["text"] == "first attempt\n"
        assert client.get(
            f"/v1/jobs/{job_id}/logs", params={"attempt_id": second["attempt_id"]}
        ).json()["items"][0]["text"] == "second attempt\n"
    engine.dispose()


def test_published_download_expires_before_file_cleanup(database_url, tmp_path):
    headers = _workers(database_url, 1)[0]
    root = tmp_path / "artifacts"
    engine = create_engine(database_url)
    with client_for(database_url, artifact_root=root) as client:
        job_id, assignment = _running_job(client, headers)
        content = _metrics_bytes()
        digest = hashlib.sha256(content).hexdigest()
        assert _log(client, assignment, headers, 1, "stdout", b"retained log\n").status_code == 200
        assert _put(client, assignment, headers, "metrics.json", content).status_code == 200
        completed = client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/complete",
            json={"fence": 1, "outcome": "SUCCEEDED", "metrics": METRICS,
                  "artifacts": {"metrics.json": digest}, "exit_code": 0},
            headers=headers,
        )
        assert completed.status_code == 200
        listed = client.get(f"/v1/jobs/{job_id}/artifacts").json()["items"]
        assert len(listed) == 1
        assert listed[0]["state"] == "COMMITTED"
        downloaded = client.get(listed[0]["download_url"])
        assert downloaded.status_code == 200
        assert downloaded.content == content
        assert downloaded.headers["X-Content-SHA256"] == digest

    with Session(engine) as session, session.begin():
        job = session.get(Job, uuid.UUID(job_id))
        job.finished_at = datetime.now(timezone.utc) - timedelta(days=8)
        artifact = session.scalar(select(Artifact))
        artifact.expires_at = job.finished_at + timedelta(days=7)
        storage_key = artifact.storage_key
    with client_for(database_url, artifact_root=root) as client:
        expired = client.get(f"/v1/artifacts/{listed[0]['id']}/download")
        assert expired.status_code == 410
        assert expired.json()["code"] == "ARTIFACT_EXPIRED"
        assert client.get(f"/v1/jobs/{job_id}/artifacts").json()["items"][0]["state"] == "EXPIRED"
        detail_artifact = client.get(f"/v1/jobs/{job_id}").json()["artifacts"][0]
        assert detail_artifact["state"] == "EXPIRED"
        assert detail_artifact["sha256"] == digest
        logs = client.get(f"/v1/jobs/{job_id}/logs", params={"attempt_id": assignment["attempt_id"]})
        assert logs.json()["items"][0]["text"] is None
        assert logs.json()["items"][0]["expired"] is True
    assert (root / storage_key).exists()
    first_cleanup = cleanup_once(engine, root)
    assert first_cleanup["expired_artifacts"] == 1
    assert first_cleanup["expired_log_chunks"] == 1
    assert not (root / storage_key).exists()
    assert cleanup_once(engine, root)["expired_artifacts"] == 0
    with Session(engine) as session:
        assert session.scalar(select(Artifact)).state == "EXPIRED"
        chunk = session.scalar(select(LogChunk))
        assert chunk.payload is None
        assert chunk.payload_hash == hashlib.sha256(b"retained log\n").hexdigest()
        assert session.get(Job, uuid.UUID(job_id)) is not None
        assert session.scalar(select(SubmissionKey)).expires_at is not None
        types = [event.event_type for event in session.scalars(select(JobEvent).order_by(JobEvent.id))]
        assert "ARTIFACT_EXPIRED" in types and "LOGS_EXPIRED" in types
    engine.dispose()


def test_staging_cleanup_waits_for_attempt_end(database_url, tmp_path):
    headers = _workers(database_url, 1)[0]
    root = tmp_path / "artifacts"
    engine = create_engine(database_url)
    with client_for(database_url, artifact_root=root) as client:
        job_id, assignment = _running_job(client, headers)
        assert _put(client, assignment, headers, "metrics.json", _metrics_bytes()).status_code == 200
    with Session(engine) as session:
        key = session.scalar(select(Artifact)).storage_key
    assert cleanup_once(engine, root)["expired_artifacts"] == 0
    assert (root / key).exists()
    with Session(engine) as session, session.begin():
        attempt = session.get(Attempt, uuid.UUID(assignment["attempt_id"]))
        attempt.lease_expires_at = datetime.now(timezone.utc) - timedelta(days=2)
    assert reconcile_once(engine) == 1
    with Session(engine) as session, session.begin():
        attempt = session.get(Attempt, uuid.UUID(assignment["attempt_id"]))
        attempt.finished_at = datetime.now(timezone.utc) - timedelta(days=2)
    assert cleanup_once(engine, root)["expired_artifacts"] == 1
    with Session(engine) as session:
        assert session.scalar(select(Artifact)).state == "EXPIRED"
        assert session.get(Job, uuid.UUID(job_id)).status == "RETRY_WAIT"
    assert not (root / key).exists()
    engine.dispose()


def test_terminal_metadata_is_purged_only_after_thirty_days(database_url, tmp_path):
    engine = create_engine(database_url)
    with client_for(database_url, artifact_root=tmp_path / "artifacts") as client:
        job_id = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "purge"}).json()["id"]
        assert client.post(f"/v1/jobs/{job_id}/cancel").status_code == 200
    with Session(engine) as session, session.begin():
        session.get(Job, uuid.UUID(job_id)).finished_at = datetime.now(timezone.utc) - timedelta(days=29)
    assert cleanup_once(engine, tmp_path / "artifacts")["purged_jobs"] == 0
    with Session(engine) as session, session.begin():
        session.get(Job, uuid.UUID(job_id)).finished_at = datetime.now(timezone.utc) - timedelta(days=31)
    assert cleanup_once(engine, tmp_path / "artifacts")["purged_jobs"] == 1
    with Session(engine) as session:
        assert session.get(Job, uuid.UUID(job_id)) is None
        assert session.scalar(select(func.count()).select_from(SubmissionKey)) == 0
        assert session.scalar(select(func.count()).select_from(JobEvent)) == 0
    engine.dispose()


def test_unreferenced_upload_is_removed_after_safe_interval(database_url, tmp_path):
    root = tmp_path / "artifacts"
    root.mkdir()
    old_upload = root / ".upload-abandoned"
    old_upload.write_bytes(b"incomplete")
    recent_upload = root / ".upload-recent"
    recent_upload.write_bytes(b"pending")
    orphan_dir = root / str(uuid.uuid4())
    orphan_dir.mkdir()
    orphan = orphan_dir / ("a" * 64)
    orphan.write_bytes(b"unreferenced")
    old_time = (datetime.now(timezone.utc) - timedelta(days=2)).timestamp()
    os.utime(old_upload, (old_time, old_time))
    os.utime(orphan, (old_time, old_time))
    engine = create_engine(database_url)
    result = cleanup_once(engine, root)
    assert result["removed_unreferenced_files"] == 2
    assert not old_upload.exists()
    assert not orphan.exists()
    assert recent_upload.exists()
    engine.dispose()
