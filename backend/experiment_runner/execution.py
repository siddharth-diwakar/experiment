"""Initial one-job worker protocol. Renewable leases and recovery follow in Part 5."""

import hashlib
import json
import uuid
from datetime import timedelta

from jsonschema import Draft202012Validator
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .models import Attempt, Job, JobEvent, JobResult, Worker, WorkloadVersion, Workspace
from .service import ServiceError


ATTEMPT_SECONDS = 180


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


def _assignment(attempt: Attempt, job: Job) -> dict:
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
        if existing.status == "ACTIVE" and existing.lease_expires_at > now and job.current_attempt_id == existing.id:
            return _assignment(existing, job)
        raise ServiceError(409, "CLAIM_EXPIRED", "Claim request no longer owns an assignment")

    busy = session.scalar(
        select(Attempt.id).where(
            Attempt.worker_id == worker.id, Attempt.status == "ACTIVE", Attempt.lease_expires_at > now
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
            Job.status == "QUEUED",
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
        lease_expires_at=now + timedelta(seconds=ATTEMPT_SECONDS),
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
    return _assignment(attempt, job)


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
    if attempt.lease_expires_at <= now:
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


def complete(session: Session, worker: Worker, attempt_id: uuid.UUID, body: dict) -> dict:
    job, attempt, now = _lock_owned_attempt(session, worker, attempt_id, body["fence"])
    try:
        manifest = json.dumps(
            {"outcome": body["outcome"], "metrics": body.get("metrics"), "error_code": body.get("error_code"), "exit_code": body.get("exit_code")},
            sort_keys=True, separators=(",", ":"), allow_nan=False,
        )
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
    if body["outcome"] == "SUCCEEDED" and attempt.phase != "EXECUTING":
        raise ServiceError(409, "INVALID_TRANSITION", "Attempt has not started")

    if body["outcome"] == "SUCCEEDED":
        metrics = body.get("metrics")
        if body.get("exit_code") != 0 or not isinstance(metrics, dict) or body.get("error_code") is not None:
            raise ServiceError(422, "INVALID_RESULT", "Successful completion requires metrics and exit code zero")
        errors = list(Draft202012Validator(job.workload_version.result_schema).iter_errors(metrics))
        if errors or metrics.get("parameters") != job.resolved_parameters:
            raise ServiceError(422, "INVALID_RESULT", "Metrics do not match the approved result contract")
        attempt.phase = "PUBLISHING"
        attempt.status = "SUCCEEDED"
        job.status = "SUCCEEDED"
        job.authoritative_attempt_id = attempt.id
        job.finished_at = now
        session.add(JobResult(job_id=job.id, attempt_id=attempt.id, validated_metrics=metrics, manifest_hash=manifest_hash))
        event_type = "RESULT_COMMITTED"
        details = {}
    else:
        if not body.get("error_code") or body.get("metrics") is not None:
            raise ServiceError(422, "INVALID_FAILURE", "Failed completion requires an error code")
        attempt.status = "FAILED"
        attempt.error_code = body["error_code"]
        job.status = "FAILED"
        job.finished_at = now
        event_type = "FAILED"
        details = {"error_code": attempt.error_code}
    attempt.exit_code = body.get("exit_code")
    attempt.finished_at = now
    attempt.completion_manifest_hash = manifest_hash
    worker.last_seen_at = now
    session.add(JobEvent(job_id=job.id, attempt_id=attempt.id, event_type=event_type, safe_details=details))
    session.flush()
    return {"status": job.status, "job_id": str(job.id)}
