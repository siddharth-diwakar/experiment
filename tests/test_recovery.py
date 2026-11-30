"""Lease renewal and recovery checks against real PostgreSQL."""

import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from experiment_runner.models import Attempt, Job, JobEvent, Worker
from experiment_runner.reconciler import reconcile_once
from test_api_submissions import BODY, client_for, database_url
from test_scheduling import _workers
from test_worker_protocol import METRICS, stage_metrics


def _claim(client, headers: dict[str, str]) -> dict:
    response = client.post(
        "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers
    )
    assert response.status_code == 200, response.text
    return response.json()


def _expire(engine, attempt_id: str) -> None:
    with Session(engine) as session, session.begin():
        session.get(Attempt, uuid.UUID(attempt_id)).lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)


def test_heartbeat_renews_only_a_valid_lease_and_caps_at_deadline(database_url):
    headers = _workers(database_url, 1)[0]
    engine = create_engine(database_url)
    with client_for(database_url) as client:
        assert client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "heartbeat"}).status_code == 201
        assignment = _claim(client, headers)
        assert assignment["lease_remaining_seconds"] == 30
        attempt_id = assignment["attempt_id"]

    with Session(engine) as session, session.begin():
        attempt = session.get(Attempt, uuid.UUID(attempt_id))
        attempt.lease_expires_at = datetime.now(timezone.utc) + timedelta(seconds=3)
        attempt.attempt_deadline_at = datetime.now(timezone.utc) + timedelta(seconds=5)
    with client_for(database_url) as client:
        renewal = client.post(
            f"/internal/v1/attempts/{attempt_id}/heartbeat", json={"fence": 1}, headers=headers
        )
        assert renewal.status_code == 200, renewal.text
        assert 0 < renewal.json()["lease_remaining_seconds"] <= 5
    with Session(engine) as session:
        attempt = session.get(Attempt, uuid.UUID(attempt_id))
        assert attempt.lease_expires_at == attempt.attempt_deadline_at

    _expire(engine, attempt_id)
    with client_for(database_url) as client:
        late = client.post(
            f"/internal/v1/attempts/{attempt_id}/heartbeat", json={"fence": 1}, headers=headers
        )
        assert late.status_code == 409
        assert late.json()["code"] == "LEASE_EXPIRED"
    engine.dispose()


def test_worker_loss_retries_and_rejects_stale_publication(database_url):
    headers = _workers(database_url, 2)
    engine = create_engine(database_url)
    with client_for(database_url) as client:
        submitted = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "worker-loss"})
        assert submitted.status_code == 201
        job_id = submitted.json()["id"]
        first = _claim(client, headers[0])

    _expire(engine, first["attempt_id"])
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(lambda _: reconcile_once(engine), range(2))) == [0, 1]
    with Session(engine) as session:
        job = session.get(Job, uuid.UUID(job_id))
        assert job.status == "RETRY_WAIT"
        assert job.current_attempt_id is None
        assert job.attempt_count == 1
        assert job.resolved_parameters == BODY["parameters"]
        old = session.get(Attempt, uuid.UUID(first["attempt_id"]))
        assert (old.status, old.error_code) == ("LOST", "WORKER_LOST")
        assert [event.event_type for event in session.scalars(
            select(JobEvent).where(JobEvent.job_id == job.id).order_by(JobEvent.id)
        )] == ["SUBMITTED", "CLAIMED", "LEASE_LOST", "RETRY_SCHEDULED"]

    with client_for(database_url) as client:
        stale = client.post(
            f"/internal/v1/attempts/{first['attempt_id']}/complete",
            json={"fence": 1, "outcome": "SUCCEEDED", "metrics": METRICS, "exit_code": 0},
            headers=headers[0],
        )
        assert stale.status_code == 409
        assert stale.json()["code"] == "STALE_ATTEMPT"
        late_heartbeat = client.post(
            f"/internal/v1/attempts/{first['attempt_id']}/heartbeat",
            json={"fence": 1}, headers=headers[0],
        )
        assert late_heartbeat.status_code == 409

    with Session(engine) as session, session.begin():
        session.get(Job, uuid.UUID(job_id)).ready_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    with client_for(database_url) as client:
        second = _claim(client, headers[1])
        assert second["job_id"] == job_id
        assert second["fence"] == 2
        assert second["parameters"] == first["parameters"]
        assert second["image_digest"] == first["image_digest"]
        assert client.post(
            f"/internal/v1/attempts/{second['attempt_id']}/started",
            json={"fence": 2, "container_id": "a" * 64}, headers=headers[1],
        ).status_code == 200
        completed = client.post(
            f"/internal/v1/attempts/{second['attempt_id']}/complete",
            json={
                "fence": 2, "outcome": "SUCCEEDED", "metrics": METRICS,
                "artifacts": stage_metrics(client, second, headers[1]), "exit_code": 0,
            },
            headers=headers[1],
        )
        assert completed.status_code == 200, completed.text
        detail = client.get(f"/v1/jobs/{job_id}").json()
        assert detail["status"] == "SUCCEEDED"
        assert detail["result"] == METRICS
        assert [attempt["status"] for attempt in client.get(f"/v1/jobs/{job_id}/attempts").json()["items"]] == [
            "LOST", "SUCCEEDED"
        ]
    engine.dispose()


def test_exhausted_worker_losses_fail_explicitly(database_url):
    headers = _workers(database_url, 2)
    engine = create_engine(database_url)
    with client_for(database_url) as client:
        job_id = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "exhaustion"}).json()["id"]
    with Session(engine) as session, session.begin():
        session.get(Job, uuid.UUID(job_id)).max_attempts = 2

    for number in range(2):
        with client_for(database_url) as client:
            assignment = _claim(client, headers[number])
        _expire(engine, assignment["attempt_id"])
        assert reconcile_once(engine) == 1
        if number == 0:
            with Session(engine) as session, session.begin():
                job = session.get(Job, uuid.UUID(job_id))
                assert job.status == "RETRY_WAIT"
                job.ready_at = datetime.now(timezone.utc) - timedelta(seconds=1)

    assert reconcile_once(engine) == 0
    with client_for(database_url) as client:
        detail = client.get(f"/v1/jobs/{job_id}").json()
        assert detail["status"] == "FAILED"
        assert detail["failure_code"] == "ATTEMPTS_EXHAUSTED"
        assert detail["attempt_count"] == 2
        assert client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers[0]
        ).status_code == 204
    with Session(engine) as session:
        assert [attempt.status for attempt in session.scalars(
            select(Attempt).where(Attempt.job_id == uuid.UUID(job_id)).order_by(Attempt.attempt_no)
        )] == ["LOST", "LOST"]
    engine.dispose()


def test_temporary_worker_failure_uses_bounded_backoff(database_url):
    headers = _workers(database_url, 1)[0]
    engine = create_engine(database_url)
    with client_for(database_url) as client:
        job_id = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "temporary"}).json()["id"]
        first = _claim(client, headers)
        failed = client.post(
            f"/internal/v1/attempts/{first['attempt_id']}/complete",
            json={"fence": 1, "outcome": "FAILED", "error_code": "WORKER_TEMPORARY_FAILURE"},
            headers=headers,
        )
        assert failed.status_code == 200
        assert failed.json()["status"] == "RETRY_WAIT"
        waiting = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers
        )
        assert waiting.status_code == 204
    with Session(engine) as session, session.begin():
        job = session.get(Job, uuid.UUID(job_id))
        assert 1.5 <= (job.ready_at - datetime.now(timezone.utc)).total_seconds() <= 4
        job.ready_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    with client_for(database_url) as client:
        second = _claim(client, headers)
        assert second["fence"] == 2
        assert second["job_id"] == job_id
    engine.dispose()


def test_revoked_worker_loses_its_assignment_on_next_scan(database_url):
    headers = _workers(database_url, 2)
    engine = create_engine(database_url)
    with client_for(database_url) as client:
        job_id = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "revoked"}).json()["id"]
        assignment = _claim(client, headers[0])
    with Session(engine) as session, session.begin():
        session.get(Worker, uuid.UUID(assignment["worker_id"])).enabled = False

    assert reconcile_once(engine) == 1
    with client_for(database_url) as client:
        heartbeat = client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/heartbeat",
            json={"fence": 1}, headers=headers[0],
        )
        assert heartbeat.status_code == 403
        assert heartbeat.json()["code"] == "WORKER_FORBIDDEN"
    with Session(engine) as session, session.begin():
        job = session.get(Job, uuid.UUID(job_id))
        assert job.status == "RETRY_WAIT"
        job.ready_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    with client_for(database_url) as client:
        replacement = _claim(client, headers[1])
        assert replacement["job_id"] == job_id
        assert replacement["fence"] == 2
    engine.dispose()
