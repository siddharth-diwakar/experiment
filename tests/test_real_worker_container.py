"""Optional full protocol check with PostgreSQL and one real Docker container."""

import os
import uuid
from pathlib import Path

import docker
import pytest

from test_api_submissions import BODY, client_for, database_url
from test_worker_protocol import worker_headers
from worker.supervisor import run_assignment


@pytest.mark.docker
def test_real_container_completes_through_api(database_url):
    if not os.environ.get("EXPERIMENT_RUNNER_TEST_IMAGE_DIGEST"):
        pytest.skip("build the approved image and set EXPERIMENT_RUNNER_TEST_IMAGE_DIGEST")
    headers = worker_headers(database_url)
    scratch_root = Path("run-output/integration").resolve()
    scratch_root.mkdir(parents=True, exist_ok=True)
    with client_for(database_url) as client:
        client.headers.update(headers)
        submitted = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "real-container"})
        assert submitted.status_code == 201
        assignment = client.post(
            "/internal/v1/claims", json={"claim_request_id": str(uuid.uuid4())}
        ).json()
        docker_client = docker.from_env()
        try:
            completion = run_assignment(client, docker_client, assignment, scratch_root)
        finally:
            docker_client.close()
        assert completion["outcome"] == "SUCCEEDED", completion
        result = client.post(
            f"/internal/v1/attempts/{assignment['attempt_id']}/complete", json=completion
        )
        assert result.status_code == 200, result.text
        detail = client.get(f"/v1/jobs/{submitted.json()['id']}").json()
        assert detail["status"] == "SUCCEEDED"
        assert detail["result"] == completion["metrics"]
        assert {artifact["name"] for artifact in detail["artifacts"]} == {"metrics.json", "values.csv"}
