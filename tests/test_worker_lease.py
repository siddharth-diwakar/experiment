"""Supervisor behavior when its control-plane lease is no longer valid."""

import time
import uuid

import httpx

from test_api_submissions import BODY, DEFINITION
from worker import supervisor


class FakeContainer:
    id = "a" * 64
    status = "running"

    def __init__(self):
        self.removed = False
        self.stopped = False

    def reload(self):
        pass

    def remove(self, *, force):
        assert force
        self.removed = True

    def stop(self, *, timeout):
        assert timeout == 5
        self.stopped = True
        self.status = "exited"


class FakeDocker:
    def __init__(self):
        self.container = FakeContainer()
        self.run_count = 0
        self.images = self
        self.containers = self

    def get(self, image):
        assert image.startswith("sha256:")

    def run(self, **options):
        self.run_count += 1
        return self.container


class RejectingHeartbeatClient:
    def __init__(self):
        self.paths = []

    def post(self, path, *, json, timeout=None):
        self.paths.append(path)
        status = 409 if path.endswith("/heartbeat") else 200
        return httpx.Response(status, json={}, request=httpx.Request("POST", f"http://test{path}"))


class CancellationHeartbeatClient(RejectingHeartbeatClient):
    def post(self, path, *, json, timeout=None):
        self.paths.append(path)
        body = {"cancel_requested": True, "lease_remaining_seconds": 15} if path.endswith("/heartbeat") else {}
        return httpx.Response(200, json=body, request=httpx.Request("POST", f"http://test{path}"))


def _assignment():
    return {
        "attempt_id": str(uuid.uuid4()),
        "job_id": str(uuid.uuid4()),
        "worker_id": str(uuid.uuid4()),
        "fence": 1,
        "lease_remaining_seconds": 30,
        "image_digest": "sha256:" + "a" * 64,
        "parameters": BODY["parameters"],
        "resource_limits": DEFINITION["resource_limits"],
        "execution_policy": DEFINITION["execution"],
        "command": DEFINITION["command"],
    }


def test_denied_heartbeat_stops_container_and_prevents_completion(monkeypatch, tmp_path):
    monkeypatch.setattr(supervisor, "HEARTBEAT_SECONDS", 0)
    client = RejectingHeartbeatClient()
    docker_client = FakeDocker()

    completion = supervisor.run_assignment(client, docker_client, _assignment(), tmp_path)

    assert completion is None
    assert docker_client.container.removed
    assert len([path for path in client.paths if path.endswith("/heartbeat")]) == 1


def test_expired_local_budget_prevents_container_start(tmp_path):
    client = RejectingHeartbeatClient()
    docker_client = FakeDocker()
    completion = supervisor.run_assignment(
        client, docker_client, _assignment(), tmp_path, claim_started=time.monotonic() - 30
    )

    assert completion is None
    assert docker_client.run_count == 0
    assert client.paths == []


def test_cancellation_heartbeat_stops_container_before_ack(monkeypatch, tmp_path):
    monkeypatch.setattr(supervisor, "HEARTBEAT_SECONDS", 0)
    client = CancellationHeartbeatClient()
    docker_client = FakeDocker()

    completion = supervisor.run_assignment(client, docker_client, _assignment(), tmp_path)

    assert completion == {"cancelled": True, "fence": 1, "cleanup_confirmed": True}
    assert docker_client.container.stopped
    assert docker_client.container.removed
