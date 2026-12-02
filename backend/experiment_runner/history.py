"""Bounded attempt logs and their idempotent ingestion protocol."""

import hashlib
import uuid

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .execution import _lock_owned_attempt
from .models import JobEvent, LogChunk, Worker
from .service import ServiceError


MAX_LOG_CHUNK_BYTES = 16 * 1024
MAX_ATTEMPT_LOG_BYTES = 5 * 1024 * 1024


def mark_logs_truncated(session: Session, worker: Worker, attempt_id: uuid.UUID, fence: int) -> dict:
    job, attempt, now = _lock_owned_attempt(session, worker, attempt_id, fence)
    if attempt.logs_truncated:
        return {"truncated": True}
    if job.current_attempt_id != attempt.id or attempt.status != "ACTIVE" or job.status not in {"RUNNING", "CANCEL_REQUESTED"}:
        raise ServiceError(409, "STALE_ATTEMPT", "Attempt does not own this assignment")
    if attempt.lease_expires_at <= now or attempt.attempt_deadline_at <= now:
        raise ServiceError(409, "LEASE_EXPIRED", "Attempt lease has expired")
    attempt.logs_truncated = True
    session.add(JobEvent(
        job_id=job.id, attempt_id=attempt.id, event_type="LOG_TRUNCATED",
        safe_details={"reason": "WORKER_BUFFER_FULL"},
    ))
    return {"truncated": True}


def append_log(
    session: Session, worker: Worker, attempt_id: uuid.UUID, fence: int,
    sequence: int, stream: str, payload: bytes, checksum: str,
) -> dict:
    if sequence < 1 or stream not in {"stdout", "stderr"} or not payload or len(payload) > MAX_LOG_CHUNK_BYTES:
        raise ServiceError(422, "INVALID_LOG_CHUNK", "Log chunk has an invalid sequence, stream, or size")
    if hashlib.sha256(payload).hexdigest() != checksum:
        raise ServiceError(422, "CHECKSUM_MISMATCH", "Log checksum does not match uploaded bytes")
    job, attempt, now = _lock_owned_attempt(session, worker, attempt_id, fence)
    existing = session.get(LogChunk, (attempt_id, sequence))
    if existing:
        if existing.stream == stream and existing.payload_hash == checksum and existing.size_bytes == len(payload):
            return {"sequence": sequence, "accepted": True, "truncated": attempt.logs_truncated}
        raise ServiceError(409, "LOG_SEQUENCE_CONFLICT", "Log sequence already has different content")
    if job.current_attempt_id != attempt.id or attempt.status != "ACTIVE" or job.status not in {"RUNNING", "CANCEL_REQUESTED"}:
        raise ServiceError(409, "STALE_ATTEMPT", "Attempt does not own this assignment")
    if attempt.lease_expires_at <= now or attempt.attempt_deadline_at <= now:
        raise ServiceError(409, "LEASE_EXPIRED", "Attempt lease has expired")
    if attempt.phase not in {"EXECUTING", "PUBLISHING"}:
        raise ServiceError(409, "INVALID_TRANSITION", "Attempt has not started")
    if attempt.logs_truncated:
        return {"sequence": sequence, "accepted": False, "truncated": True}
    last_sequence, used = session.execute(select(
        func.coalesce(func.max(LogChunk.sequence), 0), func.coalesce(func.sum(LogChunk.size_bytes), 0)
    ).where(LogChunk.attempt_id == attempt.id)).one()
    if sequence != last_sequence + 1:
        raise ServiceError(409, "LOG_SEQUENCE_GAP", "Log sequence must follow the previous chunk")
    if used + len(payload) > MAX_ATTEMPT_LOG_BYTES:
        attempt.logs_truncated = True
        session.add(JobEvent(
            job_id=job.id, attempt_id=attempt.id, event_type="LOG_TRUNCATED",
            safe_details={"limit_bytes": MAX_ATTEMPT_LOG_BYTES},
        ))
        return {"sequence": sequence, "accepted": False, "truncated": True}
    session.add(LogChunk(
        attempt_id=attempt.id, sequence=sequence, stream=stream, payload=payload,
        size_bytes=len(payload), payload_hash=checksum,
    ))
    if used + len(payload) == MAX_ATTEMPT_LOG_BYTES:
        attempt.logs_truncated = True
        session.add(JobEvent(
            job_id=job.id, attempt_id=attempt.id, event_type="LOG_TRUNCATED",
            safe_details={"limit_bytes": MAX_ATTEMPT_LOG_BYTES},
        ))
    session.flush()
    return {"sequence": sequence, "accepted": True, "truncated": attempt.logs_truncated}
