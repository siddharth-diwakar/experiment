"""Worker claims, renewable leases, and fenced attempt transitions."""

import hashlib
import json
import random
import re
import uuid
from datetime import timedelta
from pathlib import Path

from jsonschema import Draft202012Validator
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .artifact_storage import file_sha256, stored_path
from .models import Artifact, Attempt, Job, JobEvent, JobResult, Worker, WorkloadVersion, Workspace
from .service import ServiceError, set_submission_key_expiry


LEASE_SECONDS = 30
ATTEMPT_SECONDS = 180
RETRYABLE_ERRORS = {"WORKER_LOST", "WORKER_TEMPORARY_FAILURE"}
ARTIFACT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


def authenticate_worker(session: Session, authorization: str | None) -> Worker:
    if not authorization or not authorization.startswith("Bearer "):
        raise ServiceError(401, "WORKER_AUTH_REQUIRED", "Worker credential is required")
    token = authorization.removeprefix("Bearer ")
    if not token:
        raise ServiceError(401, "WORKER_AUTH_REQUIRED", "Worker credential is required")
    credential_hash = hashlib.sha256(token.encode()).hexdigest()
    worker = session.scalar(
        select(Worker).where(Worker.credential_hash == credential_hash, Worker.enabled.is_(True))
    )
    if worker is None:
        raise ServiceError(403, "WORKER_FORBIDDEN", "Worker credential is invalid or revoked")
    return worker


def _assignment(attempt: Attempt, job: Job, now) -> dict:
    version = job.workload_version
    return {
        "job_id": str(job.id),
        "worker_id": str(attempt.worker_id),
        "attempt_id": str(attempt.id),
        "attempt_no": attempt.attempt_no,
        "fence": attempt.attempt_no,
        "image_digest": version.image_digest,
        "command": version.command,
        "parameters": job.resolved_parameters,
        "resource_limits": job.resolved_limits,
        "execution_policy": version.execution_policy,
        "result_schema": version.result_schema,
        "artifacts": version.artifacts,
        "lease_expires_at": attempt.lease_expires_at.isoformat(),
        "lease_remaining_seconds": max(0.0, (attempt.lease_expires_at - now).total_seconds()),
        "attempt_deadline_at": attempt.attempt_deadline_at.isoformat(),
    }


def claim_job(session: Session, worker: Worker, claim_request_id: uuid.UUID) -> dict | None:
    workspace = session.scalar(
        select(Workspace).where(Workspace.id == worker.workspace_id).with_for_update()
    )
    now = session.scalar(select(func.clock_timestamp()))
    existing = session.scalar(
        select(Attempt).where(
            Attempt.worker_id == worker.id, Attempt.claim_request_id == claim_request_id
        )
    )
    if existing:
        job = session.get(Job, existing.job_id)
        if (
            existing.status == "ACTIVE" and existing.lease_expires_at > now
            and existing.attempt_deadline_at > now and job.current_attempt_id == existing.id
            and job.status == "RUNNING"
        ):
            return _assignment(existing, job, now)
        raise ServiceError(409, "CLAIM_EXPIRED", "Claim request no longer owns an assignment")

    busy = session.scalar(
        select(Attempt.id).where(
            Attempt.worker_id == worker.id, Attempt.status == "ACTIVE",
            Attempt.lease_expires_at > now, Attempt.attempt_deadline_at > now,
        )
    )
    if busy:
        raise ServiceError(409, "WORKER_BUSY", "Worker already has a valid assignment")
    active = session.scalar(
        select(func.count()).select_from(Attempt).join(Job, Attempt.job_id == Job.id).where(
            Job.workspace_id == workspace.id,
            Job.current_attempt_id == Attempt.id,
            Attempt.status == "ACTIVE",
            Attempt.lease_expires_at > now,
            Attempt.attempt_deadline_at > now,
        )
    )
    if active >= workspace.max_active_leases:
        return None
    supported_ids = [uuid.UUID(value) for value in worker.supported_versions]
    if not supported_ids:
        return None
    job = session.scalar(
        select(Job)
        .where(
            Job.workspace_id == workspace.id,
            Job.status.in_(["QUEUED", "RETRY_WAIT"]),
            Job.ready_at <= now,
            Job.workload_version_id.in_(supported_ids),
            Job.workload_version.has(WorkloadVersion.enabled.is_(True)),
        )
        .order_by(Job.ready_at, Job.created_at, Job.id)
        .with_for_update(skip_locked=True)
        .limit(1)
    )
    if job is None:
        return None

    attempt = Attempt(
        job_id=job.id,
        attempt_no=job.attempt_count + 1,
        worker_id=worker.id,
        claim_request_id=claim_request_id,
        phase="STARTING",
        status="ACTIVE",
        lease_expires_at=now + timedelta(seconds=LEASE_SECONDS),
        attempt_deadline_at=now + timedelta(seconds=ATTEMPT_SECONDS),
    )
    session.add(attempt)
    session.flush()
    job.current_attempt_id = attempt.id
    job.attempt_count = attempt.attempt_no
    job.status = "RUNNING"
    worker.last_seen_at = now
    session.add(JobEvent(job_id=job.id, attempt_id=attempt.id, event_type="CLAIMED", safe_details={"attempt_no": attempt.attempt_no}))
    session.flush()
    return _assignment(attempt, job, now)


def _lock_owned_attempt(session: Session, worker: Worker, attempt_id: uuid.UUID, fence: int) -> tuple[Job, Attempt, object]:
    preliminary = session.get(Attempt, attempt_id)
    if preliminary is None or preliminary.worker_id != worker.id:
        raise ServiceError(404, "ATTEMPT_NOT_FOUND", "Attempt not found")
    preliminary_job = session.get(Job, preliminary.job_id)
    session.scalar(select(Workspace).where(Workspace.id == preliminary_job.workspace_id).with_for_update())
    job = session.scalar(select(Job).where(Job.id == preliminary.job_id).with_for_update().execution_options(populate_existing=True))
    attempt = session.scalar(select(Attempt).where(Attempt.id == attempt_id).with_for_update().execution_options(populate_existing=True))
    if attempt.worker_id != worker.id or attempt.attempt_no != fence:
        raise ServiceError(409, "STALE_ATTEMPT", "Attempt does not own this assignment")
    now = session.scalar(select(func.clock_timestamp()))
    return job, attempt, now


def started(session: Session, worker: Worker, attempt_id: uuid.UUID, fence: int, container_id: str) -> dict:
    job, attempt, now = _lock_owned_attempt(session, worker, attempt_id, fence)
    if job.current_attempt_id != attempt.id or attempt.status != "ACTIVE" or job.status != "RUNNING":
        raise ServiceError(409, "STALE_ATTEMPT", "Attempt does not own this assignment")
    if attempt.lease_expires_at <= now or attempt.attempt_deadline_at <= now:
        raise ServiceError(409, "LEASE_EXPIRED", "Attempt lease has expired")
    if attempt.phase == "STARTING":
        attempt.phase = "EXECUTING"
        attempt.started_at = now
        attempt.container_id = container_id
        worker.last_seen_at = now
        session.add(JobEvent(job_id=job.id, attempt_id=attempt.id, event_type="STARTED", safe_details={}))
    elif attempt.container_id != container_id:
        raise ServiceError(409, "START_CONFLICT", "Attempt was started with a different container")
    return {"status": job.status, "phase": attempt.phase}


def heartbeat(session: Session, worker: Worker, attempt_id: uuid.UUID, fence: int) -> dict:
    job, attempt, now = _lock_owned_attempt(session, worker, attempt_id, fence)
    if job.current_attempt_id != attempt.id or attempt.status != "ACTIVE" or job.status not in {"RUNNING", "CANCEL_REQUESTED"}:
        raise ServiceError(409, "STALE_ATTEMPT", "Attempt does not own this assignment")
    if attempt.lease_expires_at <= now or attempt.attempt_deadline_at <= now:
        raise ServiceError(409, "LEASE_EXPIRED", "Attempt lease has expired")
    deadline = job.cancellation_deadline_at if job.status == "CANCEL_REQUESTED" else None
    attempt.lease_expires_at = min(
        now + timedelta(seconds=LEASE_SECONDS), attempt.attempt_deadline_at,
        deadline or attempt.attempt_deadline_at,
    )
    worker.last_seen_at = now
    session.add(JobEvent(job_id=job.id, attempt_id=attempt.id, event_type="HEARTBEAT", safe_details={}))
    return {
        "status": job.status,
        "cancel_requested": job.status == "CANCEL_REQUESTED",
        "lease_expires_at": attempt.lease_expires_at.isoformat(),
        "lease_remaining_seconds": (attempt.lease_expires_at - now).total_seconds(),
        "attempt_deadline_at": attempt.attempt_deadline_at.isoformat(),
    }


def finish_cancellation(session: Session, job: Job, attempt: Attempt, now, *, cleanup_confirmed: bool) -> None:
    attempt.status = "CANCELLED"
    attempt.error_code = "USER_CANCELLED"
    attempt.cleanup_confirmed = cleanup_confirmed
    attempt.finished_at = now
    job.status = "CANCELLED"
    job.current_attempt_id = None
    job.finished_at = now
    set_submission_key_expiry(session, job.id, now)
    session.add(JobEvent(
        job_id=job.id, attempt_id=attempt.id, event_type="CANCELLED",
        safe_details={"cleanup_confirmed": cleanup_confirmed},
    ))


def acknowledge_cancelled(session: Session, worker: Worker, attempt_id: uuid.UUID, fence: int, cleanup_confirmed: bool) -> dict:
    job, attempt, now = _lock_owned_attempt(session, worker, attempt_id, fence)
    if job.status == "CANCELLED" and attempt.status == "CANCELLED":
        if cleanup_confirmed and not attempt.cleanup_confirmed:
            attempt.cleanup_confirmed = True
            session.add(JobEvent(
                job_id=job.id, attempt_id=attempt.id, event_type="CLEANUP_CONFIRMED", safe_details={},
            ))
        return {"status": job.status, "job_id": str(job.id), "cleanup_confirmed": attempt.cleanup_confirmed}
    if job.current_attempt_id != attempt.id or job.status != "CANCEL_REQUESTED" or attempt.status != "ACTIVE":
        raise ServiceError(409, "STALE_ATTEMPT", "Attempt does not own this cancellation")
    if attempt.lease_expires_at <= now or attempt.attempt_deadline_at <= now:
        raise ServiceError(409, "LEASE_EXPIRED", "Attempt lease has expired")
    finish_cancellation(session, job, attempt, now, cleanup_confirmed=cleanup_confirmed)
    session.flush()
    return {"status": job.status, "job_id": str(job.id), "cleanup_confirmed": attempt.cleanup_confirmed}


def _owned_artifact_attempt(session: Session, worker: Worker, attempt_id: uuid.UUID, fence: int, name: str):
    job, attempt, now = _lock_owned_attempt(session, worker, attempt_id, fence)
    if job.current_attempt_id != attempt.id or attempt.status != "ACTIVE" or job.status != "RUNNING":
        raise ServiceError(409, "STALE_ATTEMPT", "Attempt does not own this assignment")
    if attempt.lease_expires_at <= now or attempt.attempt_deadline_at <= now:
        raise ServiceError(409, "LEASE_EXPIRED", "Attempt lease has expired")
    if attempt.phase not in {"EXECUTING", "PUBLISHING"}:
        raise ServiceError(409, "INVALID_TRANSITION", "Attempt has not started")
    if not ARTIFACT_NAME.fullmatch(name) or name not in job.workload_version.artifacts["allowed"]:
        raise ServiceError(422, "ARTIFACT_NOT_ALLOWED", "Artifact name is not allowed")
    return job, attempt


def artifact_upload_limit(session: Session, worker: Worker, attempt_id: uuid.UUID, fence: int, name: str) -> int:
    job, _ = _owned_artifact_attempt(session, worker, attempt_id, fence, name)
    limit = job.resolved_limits["upload_mib"] * 1024 * 1024
    if name == "metrics.json":
        limit = min(limit, job.resolved_limits["metrics_kib"] * 1024)
    return limit


def stage_artifact(
    session: Session, worker: Worker, attempt_id: uuid.UUID, fence: int,
    name: str, key: str, size_bytes: int, sha256: str,
) -> dict:
    job, attempt = _owned_artifact_attempt(session, worker, attempt_id, fence, name)
    existing = session.scalar(select(Artifact).where(Artifact.attempt_id == attempt.id, Artifact.name == name))
    if existing:
        if existing.sha256 == sha256 and existing.size_bytes == size_bytes and existing.storage_key == key:
            return {"name": name, "sha256": sha256, "size_bytes": size_bytes, "state": existing.state}
        raise ServiceError(409, "ARTIFACT_CONFLICT", "Artifact name already has different content")
    used = session.scalar(select(func.coalesce(func.sum(Artifact.size_bytes), 0)).where(Artifact.attempt_id == attempt.id))
    if used + size_bytes > job.resolved_limits["upload_mib"] * 1024 * 1024:
        raise ServiceError(413, "UPLOAD_LIMIT_EXCEEDED", "Attempt artifacts exceed the upload limit")
    artifact = Artifact(
        attempt_id=attempt.id, name=name, storage_key=key, size_bytes=size_bytes, sha256=sha256, state="STAGED"
    )
    session.add(artifact)
    attempt.phase = "PUBLISHING"
    session.add(JobEvent(
        job_id=job.id, attempt_id=attempt.id, event_type="ARTIFACT_STAGED",
        safe_details={"name": name, "size_bytes": size_bytes, "sha256": sha256},
    ))
    session.flush()
    return {"name": name, "sha256": sha256, "size_bytes": size_bytes, "state": artifact.state}


def _reject_json_constant(value: str):
    raise ValueError(f"invalid JSON constant: {value}")


def _verify_manifest(session: Session, job: Job, attempt: Attempt, body: dict, artifact_root: Path, now) -> None:
    manifest = body.get("artifacts")
    if not isinstance(manifest, dict):
        raise ServiceError(422, "INVALID_RESULT", "Successful completion requires an artifact manifest")
    required = set(job.workload_version.artifacts["required"])
    allowed = set(job.workload_version.artifacts["allowed"])
    if not required.issubset(manifest) or not set(manifest).issubset(allowed):
        raise ServiceError(422, "INVALID_RESULT", "Artifact manifest does not match the workload contract")
    staged = {
        artifact.name: artifact for artifact in session.scalars(
            select(Artifact).where(Artifact.attempt_id == attempt.id, Artifact.name.in_(manifest))
        )
    }
    if set(staged) != set(manifest):
        raise ServiceError(422, "INCOMPLETE_ARTIFACTS", "Artifact manifest contains files that were not staged")
    for name, digest in manifest.items():
        artifact = staged[name]
        if artifact.state != "STAGED" or artifact.sha256 != digest:
            raise ServiceError(409, "ARTIFACT_CONFLICT", "Artifact manifest differs from staged files")
        try:
            path = stored_path(artifact_root, artifact.storage_key)
            if path.stat().st_size != artifact.size_bytes or file_sha256(path) != digest:
                raise ServiceError(409, "ARTIFACT_CORRUPT", "Staged artifact does not match its checksum")
        except (OSError, ValueError) as error:
            raise ServiceError(409, "ARTIFACT_MISSING", "Staged artifact is unavailable") from error
        if name == "metrics.json":
            try:
                stored_metrics = json.loads(path.read_text(encoding="utf-8"), parse_constant=_reject_json_constant)
            except (OSError, ValueError, UnicodeError) as error:
                raise ServiceError(422, "INVALID_RESULT", "Staged metrics are not valid JSON") from error
            if stored_metrics != body["metrics"]:
                raise ServiceError(422, "INVALID_RESULT", "Staged metrics differ from completion metrics")
        artifact.state = "COMMITTED"
        artifact.expires_at = now + timedelta(days=7)


def _finish_failed_attempt(session: Session, job: Job, attempt: Attempt, now, error_code: str, *, lost: bool) -> None:
    attempt.status = "LOST" if lost else "FAILED"
    attempt.error_code = error_code
    attempt.finished_at = now
    job.current_attempt_id = None
    session.add(JobEvent(
        job_id=job.id, attempt_id=attempt.id,
        event_type="LEASE_LOST" if lost else "ATTEMPT_FAILED",
        safe_details={"error_code": error_code},
    ))
    if error_code in RETRYABLE_ERRORS and job.attempt_count < job.max_attempts:
        delay = (0 if lost else 2 ** job.attempt_count) + random.uniform(0, 2)
        job.status = "RETRY_WAIT"
        job.ready_at = now + timedelta(seconds=delay)
        session.add(JobEvent(
            job_id=job.id, attempt_id=attempt.id, event_type="RETRY_SCHEDULED",
            safe_details={"attempt_no": job.attempt_count + 1, "delay_seconds": delay},
        ))
    else:
        job.status = "FAILED"
        job.failure_code = "ATTEMPTS_EXHAUSTED" if error_code in RETRYABLE_ERRORS else error_code
        job.finished_at = now
        set_submission_key_expiry(session, job.id, now)
        session.add(JobEvent(
            job_id=job.id, attempt_id=attempt.id, event_type="FAILED",
            safe_details={"error_code": job.failure_code},
        ))


def complete(session: Session, worker: Worker, attempt_id: uuid.UUID, body: dict, artifact_root: Path) -> dict:
    job, attempt, now = _lock_owned_attempt(session, worker, attempt_id, body["fence"])
    manifest_data = {
        "outcome": body["outcome"], "metrics": body.get("metrics"),
        "error_code": body.get("error_code"), "exit_code": body.get("exit_code"),
    }
    if body.get("artifacts") is not None:
        manifest_data["artifacts"] = body["artifacts"]
    try:
        manifest = json.dumps(manifest_data, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as error:
        raise ServiceError(422, "INVALID_RESULT", "Completion must contain finite JSON values") from error
    manifest_hash = hashlib.sha256(manifest.encode()).hexdigest()
    if attempt.status in {"SUCCEEDED", "FAILED"}:
        if attempt.completion_manifest_hash == manifest_hash:
            return {"status": job.status, "job_id": str(job.id)}
        raise ServiceError(409, "COMPLETION_CONFLICT", "Attempt already completed with different output")
    if job.current_attempt_id != attempt.id or attempt.status != "ACTIVE" or job.status != "RUNNING":
        raise ServiceError(409, "STALE_ATTEMPT", "Attempt does not own this assignment")
    if attempt.lease_expires_at <= now or attempt.attempt_deadline_at <= now:
        raise ServiceError(409, "LEASE_EXPIRED", "Attempt lease has expired")
    if body["outcome"] == "SUCCEEDED" and attempt.phase not in {"EXECUTING", "PUBLISHING"}:
        raise ServiceError(409, "INVALID_TRANSITION", "Attempt has not started")

    if body["outcome"] == "SUCCEEDED":
        metrics = body.get("metrics")
        if body.get("exit_code") != 0 or not isinstance(metrics, dict) or body.get("error_code") is not None:
            raise ServiceError(422, "INVALID_RESULT", "Successful completion requires metrics and exit code zero")
        errors = list(Draft202012Validator(job.workload_version.result_schema).iter_errors(metrics))
        if errors or metrics.get("parameters") != job.resolved_parameters:
            raise ServiceError(422, "INVALID_RESULT", "Metrics do not match the approved result contract")
        _verify_manifest(session, job, attempt, body, artifact_root, now)
        attempt.phase = "PUBLISHING"
        attempt.status = "SUCCEEDED"
        job.status = "SUCCEEDED"
        job.authoritative_attempt_id = attempt.id
        job.finished_at = now
        set_submission_key_expiry(session, job.id, now)
        session.add(JobResult(job_id=job.id, attempt_id=attempt.id, validated_metrics=metrics, manifest_hash=manifest_hash))
        session.add(JobEvent(job_id=job.id, attempt_id=attempt.id, event_type="RESULT_COMMITTED", safe_details={}))
    else:
        if not body.get("error_code") or body.get("metrics") is not None or body.get("artifacts") is not None:
            raise ServiceError(422, "INVALID_FAILURE", "Failed completion requires an error code")
        _finish_failed_attempt(session, job, attempt, now, body["error_code"], lost=False)
    attempt.exit_code = body.get("exit_code")
    attempt.finished_at = now
    attempt.completion_manifest_hash = manifest_hash
    worker.last_seen_at = now
    session.flush()
    return {"status": job.status, "job_id": str(job.id)}
