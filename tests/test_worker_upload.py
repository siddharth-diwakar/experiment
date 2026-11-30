"""Worker artifact upload behavior without a Docker daemon."""

import hashlib
import json
import time
import uuid

import httpx
import pytest

from test_api_submissions import BODY, DEFINITION
from test_worker_protocol import METRICS
from worker.supervisor import ArtifactStorageFull, CancellationRequested, upload_artifacts


class UploadClient:
    def __init__(self, *, storage_full=False, lose_first_response=False, cancel_requested=False):
        self.storage_full = storage_full
        self.lose_first_response = lose_first_response
        self.cancel_requested = cancel_requested
        self.uploads = []

    def post(self, path, *, json, timeout):
        assert path.endswith("/heartbeat")
        return httpx.Response(
            200, json={"lease_remaining_seconds": 30, "cancel_requested": self.cancel_requested},
            request=httpx.Request("POST", f"http://test{path}"),
        )

    def put(self, path, *, content, headers, timeout):
        self.uploads.append((path, content, headers))
        if self.lose_first_response and len(self.uploads) == 1:
            raise httpx.ReadError("response lost")
        status = 507 if self.storage_full else 200
        return httpx.Response(
            status, json={"sha256": hashlib.sha256(content).hexdigest()},
            request=httpx.Request("PUT", f"http://test{path}"),
        )


def _assignment():
    return {
        "attempt_id": str(uuid.uuid4()),
        "fence": 1,
        "parameters": BODY["parameters"],
        "resource_limits": DEFINITION["resource_limits"],
    }


def test_upload_retries_lost_response_with_identical_bytes(tmp_path):
    metrics = json.dumps(METRICS, sort_keys=True).encode()
    (tmp_path / "metrics.json").write_bytes(metrics)
    (tmp_path / "values.csv").write_bytes(b"index,value\n0,1\n")
    client = UploadClient(lose_first_response=True)

    manifest = upload_artifacts(client, _assignment(), tmp_path, time.monotonic() + 25)

    assert manifest == {
        "metrics.json": hashlib.sha256(metrics).hexdigest(),
        "values.csv": hashlib.sha256(b"index,value\n0,1\n").hexdigest(),
    }
    assert client.uploads[0] == client.uploads[1]
    for _, content, headers in client.uploads:
        assert headers["X-Content-SHA256"] == hashlib.sha256(content).hexdigest()


def test_storage_full_is_reported_as_explicit_failure(tmp_path):
    (tmp_path / "metrics.json").write_text("{}", encoding="utf-8")
    with pytest.raises(ArtifactStorageFull):
        upload_artifacts(UploadClient(storage_full=True), _assignment(), tmp_path, time.monotonic() + 25)


def test_cancel_before_upload_sends_no_artifact(tmp_path):
    (tmp_path / "metrics.json").write_text("{}", encoding="utf-8")
    client = UploadClient(cancel_requested=True)
    with pytest.raises(CancellationRequested):
        upload_artifacts(client, _assignment(), tmp_path, time.monotonic() + 25)
    assert client.uploads == []
