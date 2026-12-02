"""Expire diagnostic bytes and purge terminal jobs after their retention window."""

import argparse
import time
import uuid
from datetime import timedelta
from pathlib import Path

from sqlalchemy import and_, create_engine, delete, exists, func, or_, select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from .artifact_storage import stored_path
from .models import Artifact, Attempt, BrowserSession, Job, JobEvent, JobResult, LogChunk, SubmissionKey, Workspace
from .settings import Settings


FILE_DAYS = 7
STAGING_HOURS = 24
METADATA_DAYS = 30
TERMINAL_STATES = {"SUCCEEDED", "FAILED", "CANCELLED"}


def _expire_artifact(engine: Engine, root: Path, artifact_id: uuid.UUID) -> bool:
    with Session(engine) as session, session.begin():
        preliminary = session.get(Artifact, artifact_id)
        if preliminary is None:
            return False
        preliminary_attempt = session.get(Attempt, preliminary.attempt_id)
        preliminary_job = session.get(Job, preliminary_attempt.job_id)
        session.scalar(select(Workspace).where(Workspace.id == preliminary_job.workspace_id).with_for_update())
        job = session.scalar(select(Job).where(Job.id == preliminary_job.id).with_for_update().execution_options(populate_existing=True))
        attempt = session.scalar(select(Attempt).where(Attempt.id == preliminary_attempt.id).with_for_update().execution_options(populate_existing=True))
        artifact = session.scalar(select(Artifact).where(Artifact.id == artifact_id).with_for_update().execution_options(populate_existing=True))
        now = session.scalar(select(func.clock_timestamp()))
        changed = False
        if (
            artifact.state == "COMMITTED" and job.authoritative_attempt_id == attempt.id
            and job.status in TERMINAL_STATES and job.finished_at
            and job.finished_at + timedelta(days=FILE_DAYS) <= now
        ):
            artifact.state = "EXPIRED"
            artifact.expires_at = job.finished_at + timedelta(days=FILE_DAYS)
            session.add(JobEvent(
                job_id=job.id, attempt_id=attempt.id, event_type="ARTIFACT_EXPIRED",
                safe_details={"name": artifact.name, "sha256": artifact.sha256},
            ))
            changed = True
        elif (
            artifact.state == "STAGED" and attempt.status != "ACTIVE" and attempt.finished_at
            and attempt.finished_at + timedelta(hours=STAGING_HOURS) <= now
        ):
            artifact.state = "EXPIRED"
            artifact.expires_at = attempt.finished_at + timedelta(hours=STAGING_HOURS)
            session.add(JobEvent(
                job_id=job.id, attempt_id=attempt.id, event_type="STAGED_ARTIFACT_EXPIRED",
                safe_details={"name": artifact.name, "sha256": artifact.sha256},
            ))
            changed = True
        if artifact.state != "EXPIRED":
            return False
        session.flush()
        other_reference = session.scalar(select(Artifact.id).where(
            Artifact.storage_key == artifact.storage_key, Artifact.id != artifact.id,
            Artifact.state != "EXPIRED",
        ).limit(1))
        key = artifact.storage_key if other_reference is None else None
    if key:
        stored_path(root, key).unlink(missing_ok=True)
    return changed


def _expire_logs(engine: Engine, attempt_id: uuid.UUID) -> int:
    with Session(engine) as session, session.begin():
        preliminary = session.get(Attempt, attempt_id)
        if preliminary is None:
            return 0
        preliminary_job = session.get(Job, preliminary.job_id)
        session.scalar(select(Workspace).where(Workspace.id == preliminary_job.workspace_id).with_for_update())
        job = session.scalar(select(Job).where(Job.id == preliminary_job.id).with_for_update().execution_options(populate_existing=True))
        attempt = session.scalar(select(Attempt).where(Attempt.id == attempt_id).with_for_update().execution_options(populate_existing=True))
        now = session.scalar(select(func.clock_timestamp()))
        if job.status not in TERMINAL_STATES or not job.finished_at or job.finished_at + timedelta(days=FILE_DAYS) > now:
            return 0
        chunks = session.scalars(select(LogChunk).where(
            LogChunk.attempt_id == attempt.id, LogChunk.payload.is_not(None)
        ).with_for_update()).all()
        if not chunks:
            return 0
        for chunk in chunks:
            chunk.payload = None
            chunk.expired_at = now
        session.add(JobEvent(
            job_id=job.id, attempt_id=attempt.id, event_type="LOGS_EXPIRED",
            safe_details={"chunk_count": len(chunks)},
        ))
        return len(chunks)


def _purge_job(engine: Engine, root: Path, job_id: uuid.UUID) -> bool:
    with Session(engine) as session, session.begin():
        preliminary = session.get(Job, job_id)
        if preliminary is None:
            return False
        session.scalar(select(Workspace).where(Workspace.id == preliminary.workspace_id).with_for_update())
        job = session.scalar(select(Job).where(Job.id == job_id).with_for_update().execution_options(populate_existing=True))
        now = session.scalar(select(func.clock_timestamp()))
        if job.status not in TERMINAL_STATES or not job.finished_at or job.finished_at + timedelta(days=METADATA_DAYS) > now:
            return False
        if session.scalar(select(Job.id).where(Job.parent_job_id == job.id).limit(1)):
            return False
        attempts = session.scalars(select(Attempt).where(Attempt.job_id == job.id).order_by(Attempt.id).with_for_update()).all()
        attempt_ids = [attempt.id for attempt in attempts]
        artifacts = session.scalars(select(Artifact).where(Artifact.attempt_id.in_(attempt_ids))).all() if attempt_ids else []
        if any(artifact.state != "EXPIRED" or stored_path(root, artifact.storage_key).exists() for artifact in artifacts):
            return False
        if attempt_ids and session.scalar(select(LogChunk.attempt_id).where(
            LogChunk.attempt_id.in_(attempt_ids), LogChunk.payload.is_not(None)
        ).limit(1)):
            return False
        job.current_attempt_id = None
        job.authoritative_attempt_id = None
        session.flush()
        session.execute(delete(JobResult).where(JobResult.job_id == job.id))
        if attempt_ids:
            session.execute(delete(LogChunk).where(LogChunk.attempt_id.in_(attempt_ids)))
            session.execute(delete(Artifact).where(Artifact.attempt_id.in_(attempt_ids)))
        session.execute(delete(JobEvent).where(JobEvent.job_id == job.id))
        session.execute(delete(SubmissionKey).where(SubmissionKey.job_id == job.id))
        if attempt_ids:
            session.execute(delete(Attempt).where(Attempt.id.in_(attempt_ids)))
        session.delete(job)
        return True


def _remove_unreferenced_files(engine: Engine, root: Path, now) -> int:
    if not root.exists():
        return 0
    cutoff = now.timestamp() - STAGING_HOURS * 3600
    removed = 0
    for path in root.iterdir():
        if path.is_file() and path.name.startswith(".upload-") and path.stat().st_mtime <= cutoff:
            path.unlink(missing_ok=True)
            removed += 1
        elif path.is_dir() and not path.is_symlink():
            try:
                uuid.UUID(path.name)
            except ValueError:
                continue
            for child in path.iterdir():
                if not child.is_file() or child.is_symlink() or child.stat().st_mtime > cutoff:
                    continue
                key = f"{path.name}/{child.name}"
                with Session(engine) as session:
                    referenced = session.scalar(select(Artifact.id).where(Artifact.storage_key == key).limit(1))
                if referenced is None:
                    child.unlink(missing_ok=True)
                    removed += 1
    return removed


def cleanup_once(engine: Engine, root: Path, *, batch_size: int = 100) -> dict[str, int]:
    with Session(engine) as session:
        now = session.scalar(select(func.clock_timestamp()))
        artifact_ids = session.scalars(
            select(Artifact.id).join(Attempt, Artifact.attempt_id == Attempt.id).join(Job, Attempt.job_id == Job.id)
            .where(or_(
                Artifact.state == "EXPIRED",
                and_(Artifact.state == "COMMITTED", Job.finished_at <= now - timedelta(days=FILE_DAYS)),
                and_(Artifact.state == "STAGED", Attempt.status != "ACTIVE",
                     Attempt.finished_at <= now - timedelta(hours=STAGING_HOURS)),
            )).order_by(Artifact.created_at, Artifact.id).limit(batch_size)
        ).all()
        log_attempt_ids = session.scalars(
            select(LogChunk.attempt_id).join(Attempt, LogChunk.attempt_id == Attempt.id)
            .join(Job, Attempt.job_id == Job.id)
            .where(LogChunk.payload.is_not(None), Job.finished_at <= now - timedelta(days=FILE_DAYS))
            .distinct().limit(batch_size)
        ).all()
        child = Job.__table__.alias("child")
        old_job_ids = session.scalars(
            select(Job.id).where(
                Job.status.in_(TERMINAL_STATES), Job.finished_at <= now - timedelta(days=METADATA_DAYS),
                ~exists(select(child.c.id).where(child.c.parent_job_id == Job.id)),
            ).order_by(Job.finished_at, Job.id).limit(batch_size)
        ).all()
    expired_artifacts = sum(_expire_artifact(engine, root, artifact_id) for artifact_id in artifact_ids)
    expired_logs = sum(_expire_logs(engine, attempt_id) for attempt_id in log_attempt_ids)
    unreferenced_files = _remove_unreferenced_files(engine, root, now)
    purged_jobs = sum(_purge_job(engine, root, job_id) for job_id in old_job_ids)
    with Session(engine) as session, session.begin():
        old_session_ids = session.scalars(
            select(BrowserSession.id).where(or_(
                BrowserSession.expires_at <= now, BrowserSession.revoked_at.is_not(None),
            )).order_by(BrowserSession.created_at, BrowserSession.id).limit(batch_size)
        ).all()
        if old_session_ids:
            session.execute(delete(BrowserSession).where(BrowserSession.id.in_(old_session_ids)))
    return {
        "expired_artifacts": expired_artifacts, "expired_log_chunks": expired_logs,
        "removed_unreferenced_files": unreferenced_files, "purged_jobs": purged_jobs,
        "purged_browser_sessions": len(old_session_ids),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=float, default=86400.0)
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("--interval must be positive")
    settings = Settings.from_environment()
    engine = create_engine(settings.database_url, pool_pre_ping=True)
    try:
        while True:
            print(cleanup_once(engine, settings.artifact_root), flush=True)
            if args.once:
                return 0
            time.sleep(args.interval)
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
