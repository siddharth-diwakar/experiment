"""Host-side supervisor for one approved Docker workload at a time."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import shutil
import stat
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from queue import Empty, Full, Queue

import docker
import httpx
from docker.types import LogConfig
from jsonschema import Draft202012Validator, ValidationError


HEARTBEAT_SECONDS = 5
LEASE_SAFETY_SECONDS = 5
LOG_CHUNK_BYTES = 16 * 1024
LOG_ATTEMPT_BYTES = 5 * 1024 * 1024
LOG_BUFFER_CHUNKS = 128


class LogCapture:
    """Read Docker's stdout and stderr into bounded chunks without blocking execution."""

    def __init__(self, container):
        self.container = container
        self.chunks: Queue[tuple[str, bytes]] = Queue(maxsize=LOG_BUFFER_CHUNKS)
        self.truncated = threading.Event()
        self.stopped = threading.Event()
        self.done = threading.Event()
        self.thread = threading.Thread(target=self._read, name=f"logs-{container.id[:12]}", daemon=True)
        self.enqueued_bytes = 0

    def start(self):
        self.thread.start()

    def stop(self):
        self.stopped.set()

    def mark_truncated(self):
        self.truncated.set()
        self.stop()

    def _enqueue(self, stream: str, payload: bytes):
        if not payload or self.stopped.is_set():
            return
        if self.enqueued_bytes + len(payload) > LOG_ATTEMPT_BYTES:
            self.mark_truncated()
            return
        try:
            self.chunks.put_nowait((stream, payload))
        except Full:
            self.mark_truncated()
            return
        self.enqueued_bytes += len(payload)

    def _read(self):
        pending = {"stdout": bytearray(), "stderr": bytearray()}
        try:
            for frame in self.container.attach(stream=True, logs=True, demux=True):
                if self.stopped.is_set():
                    break
                if isinstance(frame, bytes):
                    frame = (frame, None)
                for stream, data in zip(("stdout", "stderr"), frame):
                    if not data:
                        continue
                    buffer = pending[stream]
                    offset = 0
                    while offset < len(data) and not self.stopped.is_set():
                        room = LOG_CHUNK_BYTES - len(buffer)
                        newline = data.find(b"\n", offset, offset + room)
                        end = newline + 1 if newline >= 0 else min(len(data), offset + room)
                        buffer.extend(data[offset:end])
                        offset = end
                        if newline >= 0 or len(buffer) == LOG_CHUNK_BYTES:
                            self._enqueue(stream, bytes(buffer))
                            buffer.clear()
                    if buffer and not self.stopped.is_set():
                        self._enqueue(stream, bytes(buffer))
                        buffer.clear()
            if not self.stopped.is_set():
                for stream, buffer in pending.items():
                    self._enqueue(stream, bytes(buffer))
        except Exception as error:
            print(f"log capture error: {error}", file=sys.stderr)
            self.mark_truncated()
        finally:
            self.done.set()


class LogUploader:
    """Retry an uncertain upload with the same sequence and bytes."""

    def __init__(self, client: httpx.Client, attempt_id: str, fence: int, capture: LogCapture):
        self.client = client
        self.attempt_id = attempt_id
        self.fence = fence
        self.capture = capture
        self.sequence = 1
        self.pending: tuple[str, bytes] | None = None
        self.disabled = False
        self.reported_truncation = False

    def drain(self, lease_deadline: float):
        if self.disabled or time.monotonic() >= lease_deadline:
            return
        if self.pending is None:
            try:
                self.pending = self.capture.chunks.get_nowait()
            except Empty:
                self._report_truncation(lease_deadline)
                return
        stream, payload = self.pending
        path = f"/internal/v1/attempts/{self.attempt_id}/logs/{self.sequence}"
        headers = {
            "X-Attempt-Fence": str(self.fence), "X-Log-Stream": stream,
            "X-Content-SHA256": hashlib.sha256(payload).hexdigest(),
        }
        try:
            response = self.client.put(
                path, content=payload, headers=headers,
                timeout=min(1.0, max(0.01, lease_deadline - time.monotonic())),
            )
            if 400 <= response.status_code < 500:
                self.disabled = True
                self.capture.stop()
                return
            response.raise_for_status()
            body = response.json()
            if body.get("truncated"):
                self.reported_truncation = True
                self.capture.mark_truncated()
            if body.get("accepted"):
                self.sequence += 1
            self.pending = None
        except (httpx.TransportError, httpx.HTTPStatusError):
            return

    def _report_truncation(self, lease_deadline: float):
        if not self.capture.truncated.is_set() or self.reported_truncation:
            return
        try:
            response = self.client.post(
                f"/internal/v1/attempts/{self.attempt_id}/logs/truncated",
                json={"fence": self.fence},
                timeout=min(1.0, max(0.01, lease_deadline - time.monotonic())),
            )
            if 400 <= response.status_code < 500:
                self.disabled = True
                return
            response.raise_for_status()
            self.reported_truncation = True
        except (httpx.TransportError, httpx.HTTPStatusError):
            return

    def finish(self, lease_deadline: float):
        self.capture.thread.join(timeout=0.3)
        if not self.capture.done.is_set():
            self.capture.mark_truncated()
        deadline = min(lease_deadline, time.monotonic() + 3.0)
        while not self.disabled and time.monotonic() < deadline:
            if self.pending is None and self.capture.chunks.empty():
                self._report_truncation(deadline)
                if not self.capture.truncated.is_set() or self.reported_truncation or self.disabled:
                    return
            else:
                self.drain(deadline)
            if self.pending is not None:
                time.sleep(0.05)
            elif self.capture.truncated.is_set() and not self.reported_truncation:
                time.sleep(0.05)
        if self.pending is not None or not self.capture.chunks.empty():
            self.capture.mark_truncated()
            self.pending = None
            self._report_truncation(lease_deadline)


class ArtifactStorageFull(Exception):
    pass


class CancellationRequested(Exception):
    pass


def post_with_retry(client: httpx.Client, path: str, body: dict) -> httpx.Response:
    """Retry an uncertain response with the same request body."""
    for attempt in range(3):
        try:
            response = client.post(path, json=body)
            response.raise_for_status()
            return response
        except httpx.TransportError:
            if attempt == 2:
                raise
            time.sleep(0.5 * (attempt + 1))
    raise AssertionError("unreachable")


def _local_lease_deadline(request_started: float, response: dict) -> float:
    """Use server-provided lease time and the local monotonic request start."""
    return request_started + max(0, response["lease_remaining_seconds"] - LEASE_SAFETY_SECONDS)


def _renew_lease(client: httpx.Client, attempt_id: str, fence: int, local_deadline: float) -> tuple[dict, float] | None:
    path = f"/internal/v1/attempts/{attempt_id}/heartbeat"
    while True:
        request_started = time.monotonic()
        remaining = local_deadline - request_started
        if remaining <= 0:
            return None
        try:
            response = client.post(path, json={"fence": fence}, timeout=min(3.0, remaining))
            if 400 <= response.status_code < 500:
                return None
            response.raise_for_status()
            return response.json(), request_started
        except (httpx.TransportError, httpx.HTTPStatusError):
            time.sleep(min(0.5, max(0, local_deadline - time.monotonic())))


def output_files(output_dir: Path, scratch_limit: int) -> dict[str, Path]:
    files: dict[str, Path] = {}
    total = 0
    for path in output_dir.iterdir():
        mode = path.lstat().st_mode
        if not stat.S_ISREG(mode):
            raise ValueError("output contains a directory, symlink, or special file")
        files[path.name] = path
        total += path.stat().st_size
        if total > scratch_limit:
            raise ValueError("output exceeds the scratch allowance")
    return files


def validate_result(assignment: dict, output_dir: Path) -> dict:
    limits = assignment["resource_limits"]
    files = output_files(output_dir, limits["scratch_mib"] * 1024 * 1024)
    required = set(assignment["artifacts"]["required"])
    allowed = set(assignment["artifacts"]["allowed"])
    if not required.issubset(files) or not set(files).issubset(allowed):
        raise ValueError("required output is missing or an unexpected file was produced")
    if sum(path.stat().st_size for path in files.values()) > limits["upload_mib"] * 1024 * 1024:
        raise ValueError("output exceeds the upload limit")
    metrics_path = files["metrics.json"]
    if metrics_path.stat().st_size > limits["metrics_kib"] * 1024:
        raise ValueError("metrics.json is too large")
    metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
    Draft202012Validator(assignment["result_schema"]).validate(metrics)
    if not isinstance(metrics, dict):
        raise ValueError("metrics.json must contain an object")
    if metrics.get("parameters") != assignment["parameters"]:
        raise ValueError("metrics parameters differ from the accepted job")
    json.dumps(metrics, allow_nan=False)
    return metrics


def upload_artifacts(
    client: httpx.Client, assignment: dict, output_dir: Path, lease_deadline: float
) -> dict[str, str] | None:
    manifest = {}
    for name, path in sorted(output_files(output_dir, assignment["resource_limits"]["scratch_mib"] * 1024 * 1024).items()):
        renewed = _renew_lease(client, assignment["attempt_id"], assignment["fence"], lease_deadline)
        if renewed is None:
            return None
        if renewed[0].get("cancel_requested"):
            raise CancellationRequested
        lease_deadline = _local_lease_deadline(renewed[1], renewed[0])
        content = path.read_bytes()
        digest = hashlib.sha256(content).hexdigest()
        url = f"/internal/v1/attempts/{assignment['attempt_id']}/artifacts/{name}"
        headers = {"X-Attempt-Fence": str(assignment["fence"]), "X-Content-SHA256": digest}
        while True:
            remaining = lease_deadline - time.monotonic()
            if remaining <= 0:
                return None
            try:
                response = client.put(url, content=content, headers=headers, timeout=min(10.0, remaining))
                if response.status_code == 507:
                    raise ArtifactStorageFull
                if 400 <= response.status_code < 500:
                    return None
                response.raise_for_status()
                if response.json().get("sha256") != digest:
                    return None
                manifest[name] = digest
                break
            except (httpx.TransportError, httpx.HTTPStatusError):
                time.sleep(min(0.5, max(0, lease_deadline - time.monotonic())))
    renewed = _renew_lease(client, assignment["attempt_id"], assignment["fence"], lease_deadline)
    if renewed is not None and renewed[0].get("cancel_requested"):
        raise CancellationRequested
    return manifest if renewed is not None else None


def _container_options(assignment: dict, parameters_path: Path, output_dir: Path) -> dict:
    limits = assignment["resource_limits"]
    policy = assignment["execution_policy"]
    if policy["network"] != "none" or not policy["read_only_root"] or not policy["drop_capabilities"]:
        raise ValueError("unsupported execution policy")
    command = assignment["command"]
    if not command:
        raise ValueError("approved workload has no command")
    memory_bytes = limits["memory_mib"] * 1024 * 1024
    return {
        "image": assignment["image_digest"],
        "entrypoint": [command[0]],
        "command": command[1:],
        "detach": True,
        "network_disabled": True,
        "read_only": True,
        "user": policy["user"],
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "mem_limit": memory_bytes,
        "memswap_limit": memory_bytes,
        "nano_cpus": int(limits["cpus"] * 1_000_000_000),
        "pids_limit": limits["pids"],
        "log_config": LogConfig(type=LogConfig.types.JSON, config={"max-size": "5m", "max-file": "1"}),
        "tmpfs": {"/tmp": "rw,nosuid,noexec,size=64m"},
        "volumes": {
            str(parameters_path): {"bind": "/run/parameters.json", "mode": "ro"},
            str(output_dir): {"bind": "/output", "mode": "rw"},
        },
        "labels": {
            "experiment-runner.worker-id": assignment["worker_id"],
            "experiment-runner.job-id": assignment["job_id"],
            "experiment-runner.attempt-id": assignment["attempt_id"],
        },
    }


def run_assignment(
    client: httpx.Client, docker_client: docker.DockerClient, assignment: dict, scratch_root: Path,
    *, claim_started: float | None = None,
) -> dict | None:
    attempt_id = assignment["attempt_id"]
    fence = assignment["fence"]
    lease_deadline = _local_lease_deadline(time.monotonic() if claim_started is None else claim_started, assignment)
    next_heartbeat = time.monotonic() + HEARTBEAT_SECONDS
    work_dir = None
    container = None
    log_capture = None
    log_uploader = None

    def stop_for_cancellation() -> dict:
        nonlocal container
        cleanup_confirmed = False
        if container is not None:
            try:
                container.reload()
                if container.status not in {"exited", "dead"}:
                    container.stop(timeout=5)
                if log_uploader is not None:
                    log_uploader.finish(lease_deadline)
                container.remove(force=True)
                container = None
                cleanup_confirmed = True
            except docker.errors.DockerException:
                pass
        return {"cancelled": True, "fence": fence, "cleanup_confirmed": cleanup_confirmed}

    try:
        work_dir = Path(tempfile.mkdtemp(prefix=f"attempt-{attempt_id}-", dir=scratch_root))
        work_dir.chmod(0o755)
        output_dir = work_dir / "output"
        output_dir.mkdir(mode=0o777)
        output_dir.chmod(0o777)
        parameters_path = work_dir / "parameters.json"
        parameters_path.write_text(json.dumps(assignment["parameters"], sort_keys=True), encoding="utf-8")
        parameters_path.chmod(0o444)
        if time.monotonic() >= lease_deadline:
            return None
        docker_client.images.get(assignment["image_digest"])
        container = docker_client.containers.run(**_container_options(assignment, parameters_path, output_dir))
        post_with_retry(
            client,
            f"/internal/v1/attempts/{attempt_id}/started",
            {"fence": fence, "container_id": container.id},
        )
        log_capture = LogCapture(container)
        log_uploader = LogUploader(client, attempt_id, fence, log_capture)
        log_capture.start()
        start = time.monotonic()
        runtime_limit = assignment["resource_limits"]["runtime_seconds"]
        scratch_limit = assignment["resource_limits"]["scratch_mib"] * 1024 * 1024
        forced_error = None
        while True:
            now = time.monotonic()
            if now >= lease_deadline:
                return None
            if now >= next_heartbeat:
                renewed = _renew_lease(client, attempt_id, fence, lease_deadline)
                if renewed is None:
                    return None
                if renewed[0].get("cancel_requested"):
                    return stop_for_cancellation()
                lease_deadline = _local_lease_deadline(renewed[1], renewed[0])
                next_heartbeat = time.monotonic() + HEARTBEAT_SECONDS
            log_uploader.drain(lease_deadline)
            container.reload()
            if container.status in {"exited", "dead"}:
                break
            try:
                output_files(output_dir, scratch_limit)
            except ValueError:
                forced_error = "OUTPUT_LIMIT_EXCEEDED"
                break
            if time.monotonic() - start > runtime_limit:
                forced_error = "TIMEOUT"
                break
            time.sleep(0.2)
        if forced_error:
            container.stop(timeout=5)
            log_uploader.finish(lease_deadline)
            return {"fence": fence, "outcome": "FAILED", "error_code": forced_error, "exit_code": None}
        log_uploader.finish(lease_deadline)
        renewed = _renew_lease(client, attempt_id, fence, lease_deadline)
        if renewed is None:
            return None
        if renewed[0].get("cancel_requested"):
            return stop_for_cancellation()
        lease_deadline = _local_lease_deadline(renewed[1], renewed[0])
        container.reload()
        state = container.attrs.get("State", {})
        exit_code = state.get("ExitCode")
        if state.get("OOMKilled"):
            return {"fence": fence, "outcome": "FAILED", "error_code": "OOM_KILLED", "exit_code": exit_code}
        if exit_code != 0:
            return {"fence": fence, "outcome": "FAILED", "error_code": "WORKLOAD_ERROR", "exit_code": exit_code}
        try:
            metrics = validate_result(assignment, output_dir)
        except (ValueError, OSError, KeyError, ValidationError) as error:
            print(f"invalid workload result: {error}", file=sys.stderr)
            return {"fence": fence, "outcome": "FAILED", "error_code": "INVALID_RESULT", "exit_code": exit_code}
        try:
            artifacts = upload_artifacts(client, assignment, output_dir, lease_deadline)
        except CancellationRequested:
            return stop_for_cancellation()
        except ArtifactStorageFull:
            return {"fence": fence, "outcome": "FAILED", "error_code": "ARTIFACT_STORAGE_FULL", "exit_code": exit_code}
        if artifacts is None:
            return None
        return {"fence": fence, "outcome": "SUCCEEDED", "metrics": metrics, "artifacts": artifacts, "exit_code": 0}
    except docker.errors.ImageNotFound:
        return {"fence": fence, "outcome": "FAILED", "error_code": "IMAGE_UNAVAILABLE", "exit_code": None}
    except docker.errors.DockerException as error:
        print(f"docker error: {error}", file=sys.stderr)
        return {"fence": fence, "outcome": "FAILED", "error_code": "WORKER_TEMPORARY_FAILURE", "exit_code": None}
    except OSError as error:
        print(f"worker filesystem error: {error}", file=sys.stderr)
        return {"fence": fence, "outcome": "FAILED", "error_code": "WORKER_TEMPORARY_FAILURE", "exit_code": None}
    finally:
        if log_capture is not None:
            log_capture.stop()
        if container is not None:
            try:
                container.remove(force=True)
            except docker.errors.DockerException:
                pass
        if work_dir is not None:
            shutil.rmtree(work_dir, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", default="http://127.0.0.1:8000")
    parser.add_argument("--scratch-root", type=Path, default=Path("run-output/worker"))
    parser.add_argument("--once", action="store_true", help="Claim at most one job")
    args = parser.parse_args()
    token = os.environ.get("EXPERIMENT_RUNNER_WORKER_TOKEN")
    if not token:
        parser.error("EXPERIMENT_RUNNER_WORKER_TOKEN is required")
    scratch_root = args.scratch_root.resolve()
    scratch_root.mkdir(parents=True, exist_ok=True)
    with httpx.Client(base_url=args.api_url, headers={"Authorization": f"Bearer {token}"}, timeout=10) as client:
        docker_client = docker.from_env()
        try:
            while True:
                claim_request_id = str(uuid.uuid4())
                claim_started = time.monotonic()
                response = post_with_retry(client, "/internal/v1/claims", {"claim_request_id": claim_request_id})
                if response.status_code == 204:
                    if args.once:
                        return 0
                    time.sleep(1 + random.uniform(0, 0.2))
                    continue
                assignment = response.json()
                completion = run_assignment(client, docker_client, assignment, scratch_root, claim_started=claim_started)
                if completion is None:
                    print(f"assignment {assignment['attempt_id']} lost its lease; container stopped", file=sys.stderr)
                    if args.once:
                        return 1
                    time.sleep(1)
                    continue
                if completion.get("cancelled"):
                    path = f"/internal/v1/attempts/{assignment['attempt_id']}/cancelled"
                    body = {"fence": completion["fence"], "cleanup_confirmed": completion["cleanup_confirmed"]}
                else:
                    path = f"/internal/v1/attempts/{assignment['attempt_id']}/complete"
                    body = completion
                result = post_with_retry(client, path, body)
                print(json.dumps({"job_id": assignment["job_id"], "status": result.json()["status"]}))
                if args.once:
                    return 0
        finally:
            docker_client.close()


if __name__ == "__main__":
    raise SystemExit(main())
