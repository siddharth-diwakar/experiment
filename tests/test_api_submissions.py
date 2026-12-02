"""PostgreSQL integration checks for durable acceptance."""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from experiment_runner.api import create_app
from experiment_runner.cli import init_demo, register_workload
from experiment_runner.models import Job, SubmissionKey, WorkloadVersion, Workspace
from experiment_runner.settings import Settings


ROOT = Path(__file__).resolve().parents[1]
DEFINITION = json.loads((ROOT / "workloads/numeric_experiment/v1/definition.json").read_text())
BODY = {
    "workload": {"name": "numeric_experiment", "version": "1"},
    "parameters": {"seed": 42, "input_size": 64, "iterations": 30},
    "label": "baseline",
}


@pytest.fixture
def database_url(monkeypatch):
    url = os.environ.get("EXPERIMENT_RUNNER_TEST_DATABASE_URL")
    if not url:
        pytest.skip("set EXPERIMENT_RUNNER_TEST_DATABASE_URL for PostgreSQL integration tests")
    if make_url(url).database != "experiment_test":
        pytest.fail("integration tests require a disposable database named experiment_test")
    monkeypatch.setenv("EXPERIMENT_RUNNER_DATABASE_URL", url)
    config = Config(str(ROOT / "backend/alembic.ini"))
    command.upgrade(config, "head")
    engine = create_engine(url)
    with engine.begin() as connection:
        connection.execute(text(
            "TRUNCATE log_chunks, artifacts, job_results, attempts, workers, job_events, submission_keys, jobs, "
            "workload_versions, users, workspaces RESTART IDENTITY CASCADE"
        ))
    with Session(engine) as session, session.begin():
        init_demo(session)
        register_workload(
            session, DEFINITION,
            os.environ.get("EXPERIMENT_RUNNER_TEST_IMAGE_DIGEST", "sha256:" + "a" * 64),
        )
    engine.dispose()
    return url


def client_for(url: str, *, artifact_root: Path = Path("run-output/artifacts")) -> TestClient:
    return TestClient(
        create_app(Settings(database_url=url, demo_mode=True, artifact_root=artifact_root)),
        client=("127.0.0.1", 50000),
    )


def test_submission_survives_app_restart_and_replays(database_url):
    with client_for(database_url) as client:
        response = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "action-1"})
        assert response.status_code == 201, response.text
        job_id = response.json()["id"]
        assert response.json()["parameters"] == BODY["parameters"]

    with client_for(database_url) as restarted_client:
        assert restarted_client.get(f"/v1/jobs/{job_id}").json()["id"] == job_id
        replay = restarted_client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "action-1"})
        assert replay.status_code == 200
        assert replay.json()["id"] == job_id
        numeric_replay = restarted_client.post(
            "/v1/jobs",
            json={**BODY, "parameters": {**BODY["parameters"], "seed": 42.0}},
            headers={"Idempotency-Key": "action-1"},
        )
        assert numeric_replay.status_code == 200
        assert numeric_replay.json()["id"] == job_id
        conflict = restarted_client.post(
            "/v1/jobs", json={**BODY, "label": "different"}, headers={"Idempotency-Key": "action-1"}
        )
        assert conflict.status_code == 409
        assert conflict.json()["code"] == "IDEMPOTENCY_CONFLICT"


def test_invalid_parameters_create_no_records(database_url):
    with client_for(database_url) as client:
        response = client.post(
            "/v1/jobs",
            json={**BODY, "parameters": {**BODY["parameters"], "input_size": 99999}},
            headers={"Idempotency-Key": "invalid"},
        )
        assert response.status_code == 422
        assert "parameters.input_size" in response.json()["field_errors"]
    with Session(create_engine(database_url)) as session:
        assert session.scalar(select(func.count()).select_from(Job)) == 0
        assert session.scalar(select(func.count()).select_from(SubmissionKey)) == 0


def test_replay_precedes_disabled_version_and_queue_limit(database_url):
    with client_for(database_url) as client:
        first = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "known"})
        assert first.status_code == 201
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        session.scalar(select(Workspace)).max_waiting_jobs = 1
        session.scalar(select(WorkloadVersion)).enabled = False
    with client_for(database_url) as client:
        replay = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "known"})
        assert replay.status_code == 200
        assert replay.json()["id"] == first.json()["id"]
    engine.dispose()


def test_admission_limit_and_known_key(database_url):
    engine = create_engine(database_url)
    with Session(engine) as session, session.begin():
        session.scalar(select(Workspace)).max_waiting_jobs = 1
    with client_for(database_url) as client:
        first = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "first"})
        second = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "second"})
        replay = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "first"})
    assert first.status_code == 201
    assert second.status_code == 429
    assert replay.status_code == 200
    assert replay.json()["id"] == first.json()["id"]
    engine.dispose()


def test_demo_identity_rejects_nonlocal_request(database_url):
    client = TestClient(
        create_app(Settings(database_url=database_url, demo_mode=True)), client=("192.0.2.1", 50000)
    )
    with client:
        response = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "remote"})
    assert response.status_code == 403
    assert response.json()["code"] == "DEMO_LOCAL_ONLY"


def test_job_list_uses_stable_cursor(database_url):
    with client_for(database_url) as client:
        first = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "one"})
        second = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "two"})
        assert first.status_code == second.status_code == 201
        page_one = client.get("/v1/jobs", params={"limit": 1, "status": "QUEUED"})
        assert page_one.status_code == 200
        assert page_one.json()["next_cursor"]
        page_two = client.get(
            "/v1/jobs", params={"limit": 1, "status": "QUEUED", "cursor": page_one.json()["next_cursor"]}
        )
        assert page_two.status_code == 200
        assert {page_one.json()["items"][0]["id"], page_two.json()["items"][0]["id"]} == {
            first.json()["id"], second.json()["id"]
        }
        assert page_two.json()["next_cursor"] is None
        assert client.get("/v1/jobs", params={"cursor": "invalid!"}).status_code == 422


def test_parallel_submissions_with_one_key_create_one_job(database_url):
    def submit():
        with client_for(database_url) as client:
            return client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "parallel"})

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(lambda _: submit(), range(2)))
    assert sorted(response.status_code for response in responses) == [200, 201]
    assert responses[0].json()["id"] == responses[1].json()["id"]
    with Session(create_engine(database_url)) as session:
        assert session.scalar(select(func.count()).select_from(Job)) == 1
