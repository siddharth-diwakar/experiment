"""Human cancellation and manual retry transitions."""

import copy
import hashlib
import uuid
from datetime import timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .models import Attempt, Job, JobEvent, SubmissionKey, User, WorkloadVersion, Workspace
from .service import ServiceError, set_submission_key_expiry


CANCELLATION_SECONDS = 15
TERMINAL_STATES = {"SUCCEEDED", "FAILED", "CANCELLED"}


def can_control(actor: User, job: Job) -> bool:
    return actor.workspace_id == job.workspace_id and (actor.role == "operator" or actor.id == job.owner_id)


def cancel_job(session: Session, actor: User, job_id: uuid.UUID) -> Job:
    session.scalar(select(Workspace).where(Workspace.id == actor.workspace_id).with_for_update())
    job = session.scalar(
        select(Job).where(Job.id == job_id, Job.workspace_id == actor.workspace_id).with_for_update()
    )
    if job is None:
        raise ServiceError(404, "JOB_NOT_FOUND", "Job not found")
    if not can_control(actor, job):
        raise ServiceError(403, "JOB_FORBIDDEN", "Only the owner or an operator can cancel this job")
    if job.status in TERMINAL_STATES or job.status == "CANCEL_REQUESTED":
        return job
    now = session.scalar(select(func.clock_timestamp()))
    job.cancellation_requested_at = now
    if job.status in {"QUEUED", "RETRY_WAIT"}:
        job.status = "CANCELLED"
        job.cancellation_deadline_at = now
        job.finished_at = now
        set_submission_key_expiry(session, job.id, now)
        session.add(JobEvent(job_id=job.id, event_type="CANCELLED", safe_details={"queued": True}))
    elif job.status == "RUNNING":
        job.status = "CANCEL_REQUESTED"
        job.cancellation_deadline_at = now + timedelta(seconds=CANCELLATION_SECONDS)
        attempt = session.scalar(select(Attempt).where(Attempt.id == job.current_attempt_id).with_for_update())
        if attempt is not None and attempt.status == "ACTIVE":
            attempt.lease_expires_at = min(attempt.lease_expires_at, job.cancellation_deadline_at)
        session.add(JobEvent(
            job_id=job.id, attempt_id=job.current_attempt_id, event_type="CANCEL_REQUESTED",
            safe_details={"deadline_at": job.cancellation_deadline_at.isoformat()},
        ))
    session.flush()
    return job


def retry_job(session: Session, actor: User, source_job_id: uuid.UUID, key: str) -> tuple[Job, bool]:
    if not key or len(key) > 128:
        raise ServiceError(422, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be 1 to 128 characters")
    workspace = session.scalar(select(Workspace).where(Workspace.id == actor.workspace_id).with_for_update())
    source = session.scalar(
        select(Job).where(Job.id == source_job_id, Job.workspace_id == workspace.id).with_for_update()
    )
    if source is None:
        raise ServiceError(404, "JOB_NOT_FOUND", "Job not found")
    if not can_control(actor, source):
        raise ServiceError(403, "JOB_FORBIDDEN", "Only the owner or an operator can retry this job")

    request_hash = hashlib.sha256(f"retry:{source.id}".encode()).hexdigest()
    mapping = session.get(SubmissionKey, (workspace.id, actor.id, "retry", key))
    if mapping:
        if mapping.canonical_request_hash != request_hash:
            raise ServiceError(409, "IDEMPOTENCY_CONFLICT", "Key was used for a different retry")
        return session.get(Job, mapping.job_id), True

    if source.status not in {"FAILED", "CANCELLED"}:
        raise ServiceError(409, "RETRY_NOT_ALLOWED", "Only failed or cancelled jobs can be retried")
    version = session.get(WorkloadVersion, source.workload_version_id)
    if not version.enabled:
        raise ServiceError(409, "WORKLOAD_DISABLED", "This workload version is disabled")
    waiting = session.scalar(select(func.count()).select_from(Job).where(
        Job.workspace_id == workspace.id, Job.status.in_(["QUEUED", "RETRY_WAIT"])
    ))
    if waiting >= workspace.max_waiting_jobs:
        raise ServiceError(429, "QUEUE_FULL", "The workspace queue is full")

    new_job = Job(
        workspace_id=workspace.id,
        owner_id=actor.id,
        workload_version_id=source.workload_version_id,
        resolved_parameters=copy.deepcopy(source.resolved_parameters),
        resolved_limits=copy.deepcopy(source.resolved_limits),
        label=source.label,
        group_id=source.group_id,
        max_attempts=source.max_attempts,
        parent_job_id=source.id,
    )
    session.add(new_job)
    session.flush()
    session.add(SubmissionKey(
        workspace_id=workspace.id, actor_id=actor.id, operation="retry", key=key,
        canonical_request_hash=request_hash, job_id=new_job.id,
    ))
    session.add(JobEvent(
        job_id=new_job.id, event_type="MANUAL_RETRY_CREATED",
        safe_details={"parent_job_id": str(source.id)},
    ))
    session.flush()
    return new_job, False
