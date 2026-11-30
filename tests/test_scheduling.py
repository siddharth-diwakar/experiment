"""Transactional claim behavior with independent clients and real PostgreSQL locks."""

import copy
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from experiment_runner.cli import register_worker, register_workload
from experiment_runner.models import Attempt, Job, WorkloadVersion, Workspace
from test_api_submissions import BODY, DEFINITION, client_for, database_url


def _workers(
    database_url: str, count: int, workload: str = "numeric_experiment:1", prefix: str = "worker"
) -> list[dict[str, str]]:
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        headers = []
        for number in range(count):
            _, token = register_worker(session, "demo", f"{prefix}-{number}", workload)
            headers.append({"Authorization": f"Bearer {token}"})
    engine.dispose()
    return headers


def _parallel_claims(database_url: str, headers: list[dict[str, str]]) -> list:
    barrier = Barrier(len(headers))

    def claim(index: int):
        with client_for(database_url) as client:
            barrier.wait(timeout=10)
            return client.post(
                "/internal/v1/claims",
                json={"claim_request_id": str(uuid.uuid4())},
                headers=headers[index],
            )

    with ThreadPoolExecutor(max_workers=len(headers)) as pool:
        return list(pool.map(claim, range(len(headers))))


def test_two_workers_claim_one_job_once(database_url):
    headers = _workers(database_url, 2)
    with client_for(database_url) as client:
        job_id = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "one-job"}).json()["id"]

    responses = _parallel_claims(database_url, headers)
    assert sorted(response.status_code for response in responses) == [200, 204]
    assignment = next(response.json() for response in responses if response.status_code == 200)
    assert assignment["job_id"] == job_id
    engine = create_engine(database_url)
    with Session(engine) as session:
        job = session.get(Job, uuid.UUID(job_id))
        assert job.current_attempt_id == uuid.UUID(assignment["attempt_id"])
        assert job.attempt_count == 1
        assert session.scalar(select(func.count()).select_from(Attempt)) == 1
    engine.dispose()


def test_parallel_claims_stop_at_workspace_capacity(database_url):
    headers = _workers(database_url, 4)
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        session.scalar(select(Workspace)).max_active_leases = 2
    with client_for(database_url) as client:
        for number in range(4):
            response = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": f"capacity-{number}"})
            assert response.status_code == 201

    responses = _parallel_claims(database_url, headers)
    assert sorted(response.status_code for response in responses) == [200, 200, 204, 204]
    assignments = [response.json() for response in responses if response.status_code == 200]
    assert len({assignment["job_id"] for assignment in assignments}) == 2
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Attempt).where(Attempt.status == "ACTIVE")) == 2
        assert session.scalar(select(func.count()).select_from(Job).where(Job.status == "QUEUED")) == 2
    engine.dispose()


def test_lost_claim_response_replays_before_busy_and_capacity_checks(database_url):
    headers = _workers(database_url, 1)[0]
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        session.scalar(select(Workspace)).max_active_leases = 1
    with client_for(database_url) as client:
        for number in range(2):
            assert client.post(
                "/v1/jobs", json=BODY, headers={"Idempotency-Key": f"replay-{number}"}
            ).status_code == 201
        claim_request_id = str(uuid.uuid4())
        first = client.post(
            "/internal/v1/claims", json={"claim_request_id": claim_request_id}, headers=headers
        )
        assert first.status_code == 200
        attempt_id = first.json()["attempt_id"]

    # A fresh connection represents a worker retry after losing the first response.
    with client_for(database_url) as client:
        replay = client.post(
            "/internal/v1/claims", json={"claim_request_id": claim_request_id}, headers=headers
        )
        assert replay.status_code == 200
        assert replay.json()["attempt_id"] == attempt_id
        new_claim = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers
        )
        assert new_claim.status_code == 409
        assert new_claim.json()["code"] == "WORKER_BUSY"

    with Session(engine) as session, session.begin():
        session.get(Attempt, uuid.UUID(attempt_id)).lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    with client_for(database_url) as client:
        expired = client.post(
            "/internal/v1/claims", json={"claim_request_id": claim_request_id}, headers=headers
        )
        assert expired.status_code == 409
        assert expired.json()["code"] == "CLAIM_EXPIRED"
    engine.dispose()


def test_claim_skips_incompatible_and_disabled_versions(database_url):
    engine = create_engine(database_url)
    second_definition = copy.deepcopy(DEFINITION)
    second_definition["version"] = "2"
    with Session(engine) as session, session.begin():
        register_workload(session, second_definition, "sha256:" + "b" * 64)
    headers_v2 = _workers(database_url, 1, "numeric_experiment:2")[0]

    with client_for(database_url) as client:
        first = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "version-one"})
        second = client.post(
            "/v1/jobs",
            json={**BODY, "workload": {"name": "numeric_experiment", "version": "2"}},
            headers={"Idempotency-Key": "version-two"},
        )
        assert first.status_code == second.status_code == 201
        claim = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers_v2
        )
        assert claim.status_code == 200
        assert claim.json()["job_id"] == second.json()["id"]

    headers_v1 = _workers(database_url, 1, prefix="version-one-worker")[0]
    with Session(engine) as session, session.begin():
        version = session.scalar(select(WorkloadVersion).where(WorkloadVersion.version == "1"))
        version.enabled = False
    with client_for(database_url) as client:
        disabled = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers_v1
        )
        assert disabled.status_code == 204
    with Session(engine) as session, session.begin():
        session.scalar(select(WorkloadVersion).where(WorkloadVersion.version == "1")).enabled = True
    with client_for(database_url) as client:
        enabled = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}, headers=headers_v1
        )
        assert enabled.status_code == 200
        assert enabled.json()["job_id"] == first.json()["id"]
    engine.dispose()
