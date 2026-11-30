"""Cancellation and manual retry behavior with PostgreSQL transaction ordering."""

import hashlib
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from experiment_runner.job_controls import cancel_job
from experiment_runner.models import Attempt, Job, JobEvent, JobResult, User, WorkloadVersion, Workspace
from experiment_runner.reconciler import reconcile_once
from experiment_runner.service import ServiceError
from test_api_submissions import BODY, client_for, database_url
from test_artifact_publication import _metrics_bytes, _put, _running_job
from test_scheduling import _workers
from test_worker_protocol import METRICS


def _success_body(assignment, digest):
    return {
        "fence": assignment["fence"], "outcome": "SUCCEEDED", "metrics": METRICS,
        "artifacts": {"metrics.json": digest}, "exit_code": 0,
    }


def test_queued_cancel_is_idempotent_and_clone_uses_new_submission(database_url):
    headers = _workers(database_url, 1)[0]
    with client_for(database_url) as client:
        submitted = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "queued-cancel"})
        assert submitted.status_code == 201
        job_id = submitted.json()["id"]
        first = client.post(f"/v1/jobs/{job_id}/cancel")
        second = client.post(f"/v1/jobs/{job_id}/cancel")
        assert first.status_code == second.status_code == 200
        assert first.json()["status"] == second.json()["status"] == "CANCELLED"
        assert first.json()["finished_at"] == second.json()["finished_at"]
        assert client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers
        ).status_code == 204

        original = client.get(f"/v1/jobs/{job_id}").json()
        assert original["actions"] == ["clone", "retry"]
        clone = client.post(
            "/v1/jobs",
            json={
                "workload": original["workload"],
                "parameters": {**original["parameters"], "seed": 99},
                "label": "adjusted clone",
            },
            headers={"Idempotency-Key": "clone-action"},
        )
        assert clone.status_code == 201
        assert clone.json()["id"] != job_id
        assert clone.json()["parameters"]["seed"] == 99
        assert client.get(f"/v1/jobs/{job_id}").json()["parameters"] == BODY["parameters"]

    engine = create_engine(database_url)
    with Session(engine) as session:
        events = session.scalars(select(JobEvent).where(JobEvent.job_id == uuid.UUID(job_id))).all()
        assert [event.event_type for event in events] == ["SUBMITTED", "CANCELLED"]
        assert session.scalar(select(func.count()).select_from(Attempt)) == 0
    engine.dispose()


def test_running_cancel_blocks_publication_and_worker_confirms_cleanup(database_url, tmp_path):
    headers = _workers(database_url, 1)[0]
    with client_for(database_url, artifact_root=tmp_path / "artifacts") as client:
        job_id, assignment = _running_job(client, headers)
        content = _metrics_bytes()
        digest = hashlib.sha256(content).hexdigest()
        assert _put(client, assignment, headers, "metrics.json", content).status_code == 200

        requested = client.post(f"/v1/jobs/{job_id}/cancel")
        assert requested.status_code == 200
        assert requested.json()["status"] == "CANCEL_REQUESTED"
        assert requested.json()["cancellation_deadline_at"]
        heartbeat = client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/heartbeat",
            json={"fence": 1}, headers=headers,
        )
        assert heartbeat.status_code == 200
        assert heartbeat.json()["cancel_requested"] is True
        assert heartbeat.json()["lease_remaining_seconds"] <= 15
        blocked = client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/complete",
            json=_success_body(assignment, digest), headers=headers,
        )
        assert blocked.status_code == 409
        assert blocked.json()["code"] == "STALE_ATTEMPT"
        ack = client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/cancelled",
            json={"fence": 1, "cleanup_confirmed": True}, headers=headers,
        )
        assert ack.status_code == 200
        assert ack.json()["status"] == "CANCELLED"
        assert ack.json()["cleanup_confirmed"] is True
        assert client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/cancelled",
            json={"fence": 1, "cleanup_confirmed": True}, headers=headers,
        ).status_code == 200
        assert client.post(f"/v1/jobs/{job_id}/cancel").json()["status"] == "CANCELLED"
        detail = client.get(f"/v1/jobs/{job_id}").json()
        assert detail["status"] == "CANCELLED"
        assert detail["result"] is None

    engine = create_engine(database_url)
    with Session(engine) as session:
        attempt = session.get(Attempt, uuid.UUID(assignment["attempt_id"]))
        assert (attempt.status, attempt.cleanup_confirmed) == ("CANCELLED", True)
        assert session.scalar(select(func.count()).select_from(JobResult)) == 0
        events = session.scalars(select(JobEvent).where(JobEvent.job_id == uuid.UUID(job_id))).all()
        assert [event.event_type for event in events].count("CANCELLED") == 1
    engine.dispose()


def test_unreachable_worker_cancels_at_deadline_and_accepts_late_cleanup(database_url):
    headers = _workers(database_url, 1)[0]
    engine = create_engine(database_url)
    with client_for(database_url) as client:
        job_id, assignment = _running_job(client, headers)
        assert client.post(f"/v1/jobs/{job_id}/cancel").json()["status"] == "CANCEL_REQUESTED"
    with Session(engine) as session, session.begin():
        job = session.get(Job, uuid.UUID(job_id))
        job.cancellation_deadline_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    assert reconcile_once(engine) == 1
    assert reconcile_once(engine) == 0
    with client_for(database_url) as client:
        assert client.get(f"/v1/jobs/{job_id}").json()["status"] == "CANCELLED"
        late = client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/cancelled",
            json={"fence": 1, "cleanup_confirmed": True}, headers=headers,
        )
        assert late.status_code == 200
        assert late.json()["cleanup_confirmed"] is True
        assert client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/complete",
            json={"fence": 1, "outcome": "SUCCEEDED", "metrics": METRICS, "exit_code": 0},
            headers=headers,
        ).status_code == 409
    with Session(engine) as session:
        attempt = session.get(Attempt, uuid.UUID(assignment["attempt_id"]))
        assert attempt.status == "CANCELLED"
        assert attempt.cleanup_confirmed is True
        assert session.scalar(select(func.count()).select_from(JobResult)) == 0
    engine.dispose()


def test_completion_and_cancel_race_has_one_terminal_outcome(database_url, tmp_path):
    headers = _workers(database_url, 1)[0]
    root = tmp_path / "artifacts"
    with client_for(database_url, artifact_root=root) as client:
        job_id, assignment = _running_job(client, headers)
        content = _metrics_bytes()
        digest = hashlib.sha256(content).hexdigest()
        assert _put(client, assignment, headers, "metrics.json", content).status_code == 200
    barrier = Barrier(2)

    def cancel():
        with client_for(database_url, artifact_root=root) as client:
            barrier.wait(timeout=10)
            return client.post(f"/v1/jobs/{job_id}/cancel")

    def complete():
        with client_for(database_url, artifact_root=root) as client:
            barrier.wait(timeout=10)
            return client.post(
                f"/internal/v1/attempts/{assignment['attempt_id']}/complete",
                json=_success_body(assignment, digest), headers=headers,
            )

    with ThreadPoolExecutor(max_workers=2) as pool:
        cancel_future = pool.submit(cancel)
        complete_future = pool.submit(complete)
        cancelled = cancel_future.result()
        completed = complete_future.result()
    assert cancelled.status_code == 200
    assert completed.status_code in {200, 409}
    engine = create_engine(database_url)
    with Session(engine) as session:
        job = session.get(Job, uuid.UUID(job_id))
        result_count = session.scalar(select(func.count()).select_from(JobResult))
        if completed.status_code == 200:
            assert job.status == "SUCCEEDED"
            assert cancelled.json()["status"] == "SUCCEEDED"
            assert result_count == 1
        else:
            assert job.status == "CANCEL_REQUESTED"
            assert cancelled.json()["status"] == "CANCEL_REQUESTED"
            assert result_count == 0
    if completed.status_code == 409:
        with client_for(database_url) as client:
            assert client.post(
                f"/internal/v1/attempts/{assignment['attempt_id']}/cancelled",
                json={"fence": 1, "cleanup_confirmed": True}, headers=headers,
            ).status_code == 200
            assert client.get(f"/v1/jobs/{job_id}").json()["status"] == "CANCELLED"
    engine.dispose()


def test_manual_retry_creates_linked_job_and_replays_known_key(database_url):
    headers = _workers(database_url, 1)[0]
    engine = create_engine(database_url)
    with client_for(database_url) as client:
        source_id, assignment = _running_job(client, headers)
        failed = client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/complete",
            json={"fence": 1, "outcome": "FAILED", "error_code": "WORKLOAD_ERROR", "exit_code": 2},
            headers=headers,
        )
        assert failed.status_code == 200
        assert failed.json()["status"] == "FAILED"
        assert client.get(f"/v1/jobs/{source_id}").json()["actions"] == ["clone", "retry"]
        retry = client.post(f"/v1/jobs/{source_id}/retry", headers={"Idempotency-Key": "retry-one"})
        assert retry.status_code == 201, retry.text
        new_id = retry.json()["id"]
        assert new_id != source_id
        assert retry.json()["parent_job_id"] == source_id
        assert retry.json()["status"] == "QUEUED"
        assert retry.json()["attempt_count"] == 0
        assert retry.json()["parameters"] == BODY["parameters"]
        replay = client.post(f"/v1/jobs/{source_id}/retry", headers={"Idempotency-Key": "retry-one"})
        assert replay.status_code == 200
        assert replay.json()["id"] == new_id
        source = client.get(f"/v1/jobs/{source_id}").json()
        assert source["status"] == "FAILED"
        assert source["attempt_count"] == 1
        assert source["parent_job_id"] is None

        other = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "other-source"})
        other_id = other.json()["id"]
        assert client.post(f"/v1/jobs/{other_id}/cancel").status_code == 200
        conflict = client.post(f"/v1/jobs/{other_id}/retry", headers={"Idempotency-Key": "retry-one"})
        assert conflict.status_code == 409
        assert conflict.json()["code"] == "IDEMPOTENCY_CONFLICT"
        assert client.post(f"/v1/jobs/{new_id}/retry", headers={"Idempotency-Key": "not-terminal"}).status_code == 409

    with Session(engine) as session, session.begin():
        session.scalar(select(WorkloadVersion)).enabled = False
    with client_for(database_url) as client:
        assert client.post(f"/v1/jobs/{source_id}/retry", headers={"Idempotency-Key": "retry-one"}).status_code == 200
        disabled = client.post(f"/v1/jobs/{source_id}/retry", headers={"Idempotency-Key": "retry-two"})
        assert disabled.status_code == 409
        assert disabled.json()["code"] == "WORKLOAD_DISABLED"
    with Session(engine) as session:
        source = session.get(Job, uuid.UUID(source_id))
        new_job = session.get(Job, uuid.UUID(new_id))
        assert new_job.resolved_limits == source.resolved_limits
        assert new_job.workload_version_id == source.workload_version_id
        assert session.scalar(select(func.count()).select_from(Attempt).where(Attempt.job_id == source.id)) == 1
    engine.dispose()


def test_contributor_cannot_cancel_someone_elses_job(database_url):
    engine = create_engine(database_url)
    with client_for(database_url) as client:
        job_id = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "owned-job"}).json()["id"]
    with Session(engine) as session, session.begin():
        workspace = session.scalar(select(Workspace))
        contributor = User(
            workspace_id=workspace.id, github_numeric_id=123, display_name="Other contributor", role="contributor"
        )
        session.add(contributor)
        session.flush()
        try:
            cancel_job(session, contributor, uuid.UUID(job_id))
        except ServiceError as error:
            assert error.status_code == 403
            assert error.code == "JOB_FORBIDDEN"
        else:
            raise AssertionError("another contributor cancelled the job")
    with Session(engine) as session:
        assert session.get(Job, uuid.UUID(job_id)).status == "QUEUED"
    engine.dispose()
