"""Worker claim and completion checks against real PostgreSQL."""

import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from experiment_runner.cli import register_worker
from experiment_runner.models import Attempt, JobResult
from test_api_submissions import BODY, client_for, database_url


METRICS = {
    "parameters": BODY["parameters"],
    "metrics": {"mean": 0.0, "stddev": 0.0, "minimum": 0.0, "maximum": 0.0, "l2_norm": 0.0},
}


def worker_headers(database_url):
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        _, token = register_worker(session, "demo", "worker-one", "numeric_experiment:1")
    engine.dispose()
    return {"Authorization": f"Bearer {token}"}


def stage_metrics(client, assignment, headers, metrics=METRICS):
    content = json.dumps(metrics, sort_keys=True, separators=(",", ":")).encode()
    digest = hashlib.sha256(content).hexdigest()
    staged = client.put(
        f"/internal/v1/attempts/{assignment['attempt_id']}/artifacts/metrics.json",
        content=content,
        headers={**headers, "X-Attempt-Fence": str(assignment["fence"]), "X-Content-SHA256": digest},
    )
    assert staged.status_code == 200, staged.text
    return {"metrics.json": digest}


def test_claim_start_and_publish_one_result(database_url):
    headers = worker_headers(database_url)
    with client_for(database_url) as client:
        submitted = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "worker-test"})
        assert submitted.status_code == 201
        job_id = submitted.json()["id"]
        request_id = str(uuid.uuid4())
        claim = client.post("/internal/v1/claims", json={"claim_request_id": request_id}, headers=headers)
        assert claim.status_code == 200, claim.text
        assignment = claim.json()
        assert assignment["job_id"] == job_id
        assert assignment["fence"] == 1
        replay = client.post("/internal/v1/claims", json={"claim_request_id": request_id}, headers=headers)
        assert replay.status_code == 200
        assert replay.json()["attempt_id"] == assignment["attempt_id"]
        attempt_id = assignment["attempt_id"]
        started = client.post(
            f"/internal/v1/attempts/{attempt_id}/started",
            json={"fence": 1, "container_id": "a" * 64}, headers=headers,
        )
        assert started.status_code == 200
        completion = {
            "fence": 1, "outcome": "SUCCEEDED", "metrics": METRICS,
            "artifacts": stage_metrics(client, assignment, headers), "exit_code": 0,
        }
        published = client.post(f"/internal/v1/attempts/{attempt_id}/complete", json=completion, headers=headers)
        assert published.status_code == 200, published.text
        assert published.json()["status"] == "SUCCEEDED"
        assert client.get(f"/v1/jobs/{job_id}").json()["result"] == METRICS
        assert client.post(f"/internal/v1/attempts/{attempt_id}/complete", json=completion, headers=headers).status_code == 200
        conflict = client.post(
            f"/internal/v1/attempts/{attempt_id}/complete",
            json={**completion, "metrics": {**METRICS, "metrics": {**METRICS["metrics"], "mean": 1}}},
            headers=headers,
        )
        assert conflict.status_code == 409
        assert client.post("/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers).status_code == 204
    with Session(create_engine(database_url)) as session:
        assert session.scalar(select(func.count()).select_from(Attempt)) == 1
        assert session.scalar(select(func.count()).select_from(JobResult)) == 1


def test_invalid_result_cannot_publish_and_failure_is_visible(database_url):
    headers = worker_headers(database_url)
    with client_for(database_url) as client:
        job_id = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "bad-result"}).json()["id"]
        attempt_id = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers
        ).json()["attempt_id"]
        client.post(
            f"/internal/v1/attempts/{attempt_id}/started",
            json={"fence": 1, "container_id": "b" * 64}, headers=headers,
        )
        rejected = client.post(
            f"/internal/v1/attempts/{attempt_id}/complete",
            json={"fence": 1, "outcome": "SUCCEEDED", "metrics": {"parameters": BODY["parameters"]}, "exit_code": 0},
            headers=headers,
        )
        assert rejected.status_code == 422
        failure = client.post(
            f"/internal/v1/attempts/{attempt_id}/complete",
            json={"fence": 1, "outcome": "FAILED", "error_code": "INVALID_RESULT", "exit_code": 0},
            headers=headers,
        )
        assert failure.status_code == 200
        detail = client.get(f"/v1/jobs/{job_id}").json()
        assert detail["status"] == "FAILED"
        assert detail["result"] is None


def test_worker_route_rejects_human_and_stale_fence(database_url):
    headers = worker_headers(database_url)
    with client_for(database_url) as client:
        assert client.post("/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}).status_code == 401
        client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "fence"})
        attempt_id = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers
        ).json()["attempt_id"]
        response = client.post(
            f"/internal/v1/attempts/{attempt_id}/started",
            json={"fence": 2, "container_id": "c" * 64}, headers=headers,
        )
        assert response.status_code == 409
        assert response.json()["code"] == "STALE_ATTEMPT"


def test_expired_attempt_cannot_publish(database_url):
    headers = worker_headers(database_url)
    with client_for(database_url) as client:
        client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "expired"})
        attempt_id = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers
        ).json()["attempt_id"]
        client.post(
            f"/internal/v1/attempts/{attempt_id}/started",
            json={"fence": 1, "container_id": "d" * 64}, headers=headers,
        )
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        attempt = session.get(Attempt, uuid.UUID(attempt_id))
        attempt.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    with client_for(database_url) as client:
        response = client.post(
            f"/internal/v1/attempts/{attempt_id}/complete",
            json={"fence": 1, "outcome": "SUCCEEDED", "metrics": METRICS, "exit_code": 0},
            headers=headers,
        )
        assert response.status_code == 409
        assert response.json()["code"] == "LEASE_EXPIRED"
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(JobResult)) == 0
    engine.dispose()
