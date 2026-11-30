"""Host-side supervisor for one approved Docker workload at a time."""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import stat
import sys
import tempfile
import time
import uuid
from pathlib import Path

import docker
import httpx
from jsonschema import Draft202012Validator, ValidationError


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


def run_assignment(client: httpx.Client, docker_client: docker.DockerClient, assignment: dict, scratch_root: Path) -> dict:
    attempt_id = assignment["attempt_id"]
    fence = assignment["fence"]
    work_dir = None
    container = None
    try:
        work_dir = Path(tempfile.mkdtemp(prefix=f"attempt-{attempt_id}-", dir=scratch_root))
        work_dir.chmod(0o755)
        output_dir = work_dir / "output"
        output_dir.mkdir(mode=0o777)
        output_dir.chmod(0o777)
        parameters_path = work_dir / "parameters.json"
        parameters_path.write_text(json.dumps(assignment["parameters"], sort_keys=True), encoding="utf-8")
        parameters_path.chmod(0o444)
        docker_client.images.get(assignment["image_digest"])
        container = docker_client.containers.run(**_container_options(assignment, parameters_path, output_dir))
        post_with_retry(
            client,
            f"/internal/v1/attempts/{attempt_id}/started",
            {"fence": fence, "container_id": container.id},
        )
        start = time.monotonic()
        runtime_limit = assignment["resource_limits"]["runtime_seconds"]
        scratch_limit = assignment["resource_limits"]["scratch_mib"] * 1024 * 1024
        forced_error = None
        while True:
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
            return {"fence": fence, "outcome": "FAILED", "error_code": forced_error, "exit_code": None}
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
        return {"fence": fence, "outcome": "SUCCEEDED", "metrics": metrics, "exit_code": 0}
    except docker.errors.ImageNotFound:
        return {"fence": fence, "outcome": "FAILED", "error_code": "IMAGE_UNAVAILABLE", "exit_code": None}
    except docker.errors.DockerException as error:
        print(f"docker error: {error}", file=sys.stderr)
        return {"fence": fence, "outcome": "FAILED", "error_code": "WORKER_TEMPORARY_FAILURE", "exit_code": None}
    except OSError as error:
        print(f"worker filesystem error: {error}", file=sys.stderr)
        return {"fence": fence, "outcome": "FAILED", "error_code": "WORKER_TEMPORARY_FAILURE", "exit_code": None}
    finally:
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
                response = post_with_retry(client, "/internal/v1/claims", {"claim_request_id": claim_request_id})
                if response.status_code == 204:
                    if args.once:
                        return 0
                    time.sleep(1 + random.uniform(0, 0.2))
                    continue
                assignment = response.json()
                completion = run_assignment(client, docker_client, assignment, scratch_root)
                result = post_with_retry(client, f"/internal/v1/attempts/{assignment['attempt_id']}/complete", completion)
                print(json.dumps({"job_id": assignment["job_id"], "status": result.json()["status"]}))
                if args.once:
                    return 0
        finally:
            docker_client.close()


if __name__ == "__main__":
    raise SystemExit(main())
