"""Recover expired worker assignments from durable PostgreSQL state."""

import argparse
import time
import uuid

from sqlalchemy import and_, create_engine, func, or_, select
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from .execution import _finish_failed_attempt, finish_cancellation
from .models import Attempt, Job, Worker, Workspace
from .settings import Settings


def _reconcile_attempt(engine: Engine, attempt_id: uuid.UUID) -> bool:
    with Session(engine) as session, session.begin():
        preliminary = session.get(Attempt, attempt_id)
        if preliminary is None or preliminary.status != "ACTIVE":
            return False
        preliminary_job = session.get(Job, preliminary.job_id)
        session.scalar(select(Workspace).where(Workspace.id == preliminary_job.workspace_id).with_for_update())
        job = session.scalar(
            select(Job).where(Job.id == preliminary.job_id).with_for_update().execution_options(populate_existing=True)
        )
        attempt = session.scalar(
            select(Attempt).where(Attempt.id == attempt_id).with_for_update().execution_options(populate_existing=True)
        )
        worker = session.get(Worker, attempt.worker_id)
        now = session.scalar(select(func.clock_timestamp()))
        if attempt.status != "ACTIVE" or job.current_attempt_id != attempt.id or job.status not in {"RUNNING", "CANCEL_REQUESTED"}:
            return False
        lease_lost = not worker.enabled or attempt.lease_expires_at <= now or attempt.attempt_deadline_at <= now
        cancel_expired = job.cancellation_deadline_at is not None and job.cancellation_deadline_at <= now
        if job.status == "CANCEL_REQUESTED" and (lease_lost or cancel_expired):
            finish_cancellation(session, job, attempt, now, cleanup_confirmed=False)
            return True
        if not lease_lost:
            return False
        _finish_failed_attempt(session, job, attempt, now, "WORKER_LOST", lost=True)
        return True


def reconcile_once(engine: Engine, *, batch_size: int = 100) -> int:
    """Process an expiry snapshot; recheck ownership after taking the state locks."""
    with Session(engine) as session:
        attempt_ids = session.scalars(
            select(Attempt.id)
            .join(Worker, Attempt.worker_id == Worker.id)
            .join(Job, Attempt.job_id == Job.id)
            .where(
                Attempt.status == "ACTIVE",
                or_(
                    Attempt.lease_expires_at <= func.clock_timestamp(),
                    Attempt.attempt_deadline_at <= func.clock_timestamp(),
                    Worker.enabled.is_(False),
                    and_(Job.status == "CANCEL_REQUESTED", Job.cancellation_deadline_at <= func.clock_timestamp()),
                ),
            )
            .order_by(Attempt.lease_expires_at, Attempt.id)
            .limit(batch_size)
        ).all()
    return sum(_reconcile_attempt(engine, attempt_id) for attempt_id in attempt_ids)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="Run one recovery scan")
    parser.add_argument("--interval", type=float, default=2.0)
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("--interval must be positive")
    engine = create_engine(Settings.from_environment().database_url, pool_pre_ping=True)
    try:
        while True:
            try:
                recovered = reconcile_once(engine)
                if recovered:
                    print(f"reconciled {recovered} expired attempt(s)", flush=True)
            except OperationalError as error:
                if args.once:
                    raise
                print(f"recovery scan could not reach the database: {error}", flush=True)
            if args.once:
                return 0
            time.sleep(args.interval)
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
