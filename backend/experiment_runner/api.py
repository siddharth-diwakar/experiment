"""Human and worker API for the experiment runner."""

import base64
import binascii
import errno
import hashlib
import ipaddress
import json
import os
import re
import tempfile
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, Header, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import create_engine, func, select, text, tuple_
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from .artifact_storage import file_sha256, publish_file, stored_path
from .execution import (
    acknowledge_cancelled, artifact_upload_limit, authenticate_worker, claim_job,
    complete, heartbeat, stage_artifact, started,
)
from .job_controls import can_control, cancel_job, retry_job
from .history import MAX_LOG_CHUNK_BYTES, append_log, mark_logs_truncated
from .human_auth import authenticate_user_token
from .models import Artifact, Attempt, Job, JobEvent, JobResult, LogChunk, User, WorkloadVersion
from .service import ServiceError, submit_job
from .settings import Settings


class WorkloadRef(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    version: str


class JobRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    workload: WorkloadRef
    parameters: dict
    label: str | None = Field(default=None, max_length=128)
    group_id: uuid.UUID | None = None


class ClaimRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    claim_request_id: uuid.UUID


class StartedRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fence: int = Field(ge=1)
    container_id: str = Field(min_length=12, max_length=64)


class HeartbeatRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fence: int = Field(ge=1)


class CancelledRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fence: int = Field(ge=1)
    cleanup_confirmed: bool


class CompleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fence: int = Field(ge=1)
    outcome: Literal["SUCCEEDED", "FAILED"]
    metrics: dict | None = None
    artifacts: dict[str, str] | None = None
    error_code: str | None = Field(default=None, max_length=50)
    exit_code: int | None = None


def _error(request: Request, status: int, code: str, message: str, fields: dict | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        headers={"Retry-After": "5"} if status == 429 else None,
        content={
            "code": code,
            "message": message,
            "field_errors": fields,
            "retryable": status in {429, 503},
            "request_id": request.state.request_id,
        },
    )


def _actor(request: Request, session: Session) -> User:
    authorization = request.headers.get("Authorization")
    if authorization is not None:
        return authenticate_user_token(session, authorization)
    if not request.app.state.settings.demo_mode:
        raise ServiceError(401, "AUTH_REQUIRED", "Human authentication is required")
    try:
        local = request.client is not None and ipaddress.ip_address(request.client.host).is_loopback
    except ValueError:
        local = False
    if not local:
        raise ServiceError(403, "DEMO_LOCAL_ONLY", "Demo access requires a loopback connection")
    actor = session.scalar(select(User).where(User.github_numeric_id == 0, User.enabled.is_(True)))
    if actor is None:
        raise ServiceError(503, "DEMO_NOT_CONFIGURED", "Run the demo setup command first")
    return actor


def _job_data(job: Job, result: JobResult | None = None) -> dict:
    return {
        "id": str(job.id),
        "status": job.status,
        "label": job.label,
        "group_id": str(job.group_id) if job.group_id else None,
        "owner_id": str(job.owner_id),
        "workload": {"name": job.workload_version.name, "version": job.workload_version.version},
        "parameters": job.resolved_parameters,
        "limits": job.resolved_limits,
        "attempt_count": job.attempt_count,
        "current_attempt_id": str(job.current_attempt_id) if job.current_attempt_id else None,
        "authoritative_attempt_id": str(job.authoritative_attempt_id) if job.authoritative_attempt_id else None,
        "max_attempts": job.max_attempts,
        "result": result.validated_metrics if result else None,
        "failure_code": job.failure_code,
        "parent_job_id": str(job.parent_job_id) if job.parent_job_id else None,
        "cancellation_requested_at": job.cancellation_requested_at.isoformat() if job.cancellation_requested_at else None,
        "cancellation_deadline_at": job.cancellation_deadline_at.isoformat() if job.cancellation_deadline_at else None,
        "created_at": job.created_at.isoformat(),
        "finished_at": job.finished_at.isoformat() if job.finished_at else None,
        "url": f"/v1/jobs/{job.id}",
    }


def _artifact_data(artifact: Artifact, job: Job, now: datetime) -> dict:
    expires_at = artifact.expires_at or (job.finished_at + timedelta(days=7) if job.finished_at else None)
    expired = artifact.state == "EXPIRED" or (expires_at is not None and expires_at <= now)
    return {
        "id": str(artifact.id), "name": artifact.name, "size_bytes": artifact.size_bytes,
        "sha256": artifact.sha256, "state": "EXPIRED" if expired else artifact.state,
        "expires_at": expires_at.isoformat() if expires_at else None,
        "download_url": None if expired else f"/v1/artifacts/{artifact.id}/download",
    }


def _encode_cursor(job: Job) -> str:
    raw = json.dumps([job.created_at.isoformat(), str(job.id)], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        timestamp, identifier = json.loads(raw)
        moment = datetime.fromisoformat(timestamp)
        if moment.tzinfo is None:
            raise ValueError("cursor timestamp lacks timezone")
        return moment, uuid.UUID(identifier)
    except (ValueError, TypeError, IndexError, binascii.Error) as error:
        raise ServiceError(422, "INVALID_CURSOR", "The jobs cursor is invalid") from error


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_environment()
    @asynccontextmanager
    async def lifespan(application: FastAPI):
        yield
        application.state.engine.dispose()

    app = FastAPI(title="Experiment Runner", version="0.1.0", lifespan=lifespan)
    app.state.settings = settings
    app.state.engine = create_engine(settings.database_url, pool_pre_ping=True)

    @app.middleware("http")
    async def request_id(request: Request, call_next):
        request.state.request_id = str(uuid.uuid4())
        response = await call_next(request)
        response.headers["X-Request-ID"] = request.state.request_id
        return response

    @app.exception_handler(ServiceError)
    async def service_error(request: Request, error: ServiceError):
        return _error(request, error.status_code, error.code, str(error), error.field_errors)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, error: RequestValidationError):
        fields = {".".join(map(str, item["loc"])): item["msg"] for item in error.errors()}
        return _error(request, 422, "INVALID_REQUEST", "Request validation failed", fields)

    @app.exception_handler(OperationalError)
    async def database_unavailable(request: Request, error: OperationalError):
        return _error(request, 503, "DATABASE_UNAVAILABLE", "Database is unavailable")

    @app.get("/health/live")
    def live():
        return {"status": "ok"}

    @app.get("/health/ready")
    def ready():
        with app.state.engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        return {"status": "ok", "checks": ["database"]}

    @app.get("/v1/me")
    def current_user(request: Request):
        with Session(app.state.engine) as session:
            actor = _actor(request, session)
            return {
                "id": str(actor.id), "display_name": actor.display_name,
                "role": actor.role, "workspace_id": str(actor.workspace_id),
            }

    @app.get("/v1/workloads")
    def workloads(request: Request):
        with Session(app.state.engine) as session:
            _actor(request, session)
            versions = session.scalars(
                select(WorkloadVersion)
                .where(WorkloadVersion.enabled.is_(True))
                .order_by(WorkloadVersion.name, WorkloadVersion.version)
            ).all()
            return {
                "items": [
                    {
                        "name": version.name,
                        "version": version.version,
                        "description": version.description,
                        "input_schema": version.input_schema,
                        "resource_limits": version.resource_profile,
                    }
                    for version in versions
                ]
            }

    @app.post("/v1/jobs")
    def submit(request: Request, body: JobRequest, idempotency_key: str = Header(alias="Idempotency-Key")):
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                actor = _actor(request, session)
                job, replay = submit_job(session, actor, body.model_dump(), idempotency_key)
                data = _job_data(job)
            return JSONResponse(status_code=200 if replay else 201, content=data)

    @app.get("/v1/jobs/{job_id}")
    def get_job(request: Request, job_id: uuid.UUID):
        with Session(app.state.engine) as session:
            actor = _actor(request, session)
            job = session.scalar(select(Job).where(Job.id == job_id, Job.workspace_id == actor.workspace_id))
            if job is None:
                raise ServiceError(404, "JOB_NOT_FOUND", "Job not found")
            data = _job_data(job, session.get(JobResult, job.id))
            artifacts = []
            if job.authoritative_attempt_id:
                artifacts = session.scalars(
                    select(Artifact).where(
                        Artifact.attempt_id == job.authoritative_attempt_id,
                        Artifact.state.in_(["COMMITTED", "EXPIRED"]),
                    ).order_by(Artifact.name)
                ).all()
            now = session.scalar(select(func.clock_timestamp()))
            data["artifacts"] = [
                _artifact_data(artifact, job, now)
                for artifact in artifacts
            ]
            actions = ["clone"]
            if can_control(actor, job):
                if job.status in {"QUEUED", "RETRY_WAIT", "RUNNING", "CANCEL_REQUESTED"}:
                    actions.append("cancel")
                if job.status in {"FAILED", "CANCELLED"}:
                    actions.append("retry")
            data["actions"] = actions
            return data

    @app.post("/v1/jobs/{job_id}/cancel")
    def cancel(request: Request, job_id: uuid.UUID):
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                actor = _actor(request, session)
                job = cancel_job(session, actor, job_id)
                data = _job_data(job, session.get(JobResult, job.id))
            return data

    @app.post("/v1/jobs/{job_id}/retry")
    def retry(request: Request, job_id: uuid.UUID, idempotency_key: str = Header(alias="Idempotency-Key")):
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                actor = _actor(request, session)
                job, replay = retry_job(session, actor, job_id, idempotency_key)
                data = _job_data(job)
            return JSONResponse(status_code=200 if replay else 201, content=data)

    @app.get("/v1/jobs/{job_id}/attempts")
    def get_attempts(request: Request, job_id: uuid.UUID):
        with Session(app.state.engine) as session:
            actor = _actor(request, session)
            job = session.scalar(select(Job).where(Job.id == job_id, Job.workspace_id == actor.workspace_id))
            if job is None:
                raise ServiceError(404, "JOB_NOT_FOUND", "Job not found")
            attempts = session.scalars(select(Attempt).where(Attempt.job_id == job.id).order_by(Attempt.attempt_no)).all()
            return {"items": [
                {
                    "id": str(attempt.id),
                    "attempt_no": attempt.attempt_no,
                    "status": attempt.status,
                    "phase": attempt.phase,
                    "error_code": attempt.error_code,
                    "cleanup_confirmed": attempt.cleanup_confirmed,
                    "logs_truncated": attempt.logs_truncated,
                    "started_at": attempt.started_at.isoformat() if attempt.started_at else None,
                    "finished_at": attempt.finished_at.isoformat() if attempt.finished_at else None,
                }
                for attempt in attempts
            ]}

    @app.get("/v1/jobs/{job_id}/logs")
    def get_logs(
        request: Request, job_id: uuid.UUID, attempt_id: uuid.UUID,
        after: int = Query(default=0, ge=0), limit: int = Query(default=100, ge=1, le=100),
    ):
        with Session(app.state.engine) as session:
            actor = _actor(request, session)
            job = session.scalar(select(Job).where(Job.id == job_id, Job.workspace_id == actor.workspace_id))
            if job is None:
                raise ServiceError(404, "JOB_NOT_FOUND", "Job not found")
            attempt = session.scalar(select(Attempt).where(Attempt.id == attempt_id, Attempt.job_id == job.id))
            if attempt is None:
                raise ServiceError(404, "ATTEMPT_NOT_FOUND", "Attempt not found")
            rows = session.scalars(
                select(LogChunk).where(LogChunk.attempt_id == attempt_id, LogChunk.sequence > after)
                .order_by(LogChunk.sequence).limit(limit + 1)
            ).all()
            page = rows[:limit]
            now = session.scalar(select(func.clock_timestamp()))
            expired_by_age = job.finished_at is not None and job.finished_at + timedelta(days=7) <= now
            return {
                "attempt_id": str(attempt_id),
                "logs_truncated": attempt.logs_truncated,
                "items": [
                    {
                        "sequence": row.sequence, "stream": row.stream,
                        "text": None if row.payload is None or expired_by_age else row.payload.decode("utf-8", errors="replace"),
                        "sha256": row.payload_hash,
                        "expired": row.payload is None or expired_by_age,
                        "ingested_at": row.ingested_at.isoformat(),
                    }
                    for row in page
                ],
                "next_cursor": page[-1].sequence if len(rows) > limit else None,
            }

    @app.get("/v1/jobs/{job_id}/events")
    def get_events(
        request: Request, job_id: uuid.UUID,
        after: int = Query(default=0, ge=0), limit: int = Query(default=100, ge=1, le=100),
    ):
        with Session(app.state.engine) as session:
            actor = _actor(request, session)
            job = session.scalar(select(Job).where(Job.id == job_id, Job.workspace_id == actor.workspace_id))
            if job is None:
                raise ServiceError(404, "JOB_NOT_FOUND", "Job not found")
            rows = session.scalars(
                select(JobEvent).where(JobEvent.job_id == job.id, JobEvent.id > after)
                .order_by(JobEvent.id).limit(limit + 1)
            ).all()
            page = rows[:limit]
            return {
                "items": [
                    {
                        "id": event.id, "attempt_id": str(event.attempt_id) if event.attempt_id else None,
                        "type": event.event_type, "details": event.safe_details,
                        "created_at": event.created_at.isoformat(),
                    }
                    for event in page
                ],
                "next_cursor": page[-1].id if len(rows) > limit else None,
            }

    @app.get("/v1/jobs/{job_id}/artifacts")
    def get_artifacts(request: Request, job_id: uuid.UUID):
        with Session(app.state.engine) as session:
            actor = _actor(request, session)
            job = session.scalar(select(Job).where(Job.id == job_id, Job.workspace_id == actor.workspace_id))
            if job is None:
                raise ServiceError(404, "JOB_NOT_FOUND", "Job not found")
            artifacts = []
            if job.authoritative_attempt_id:
                artifacts = session.scalars(
                    select(Artifact).where(
                        Artifact.attempt_id == job.authoritative_attempt_id,
                        Artifact.state.in_(["COMMITTED", "EXPIRED"]),
                    ).order_by(Artifact.name)
                ).all()
            now = session.scalar(select(func.clock_timestamp()))
            return {"items": [_artifact_data(artifact, job, now) for artifact in artifacts]}

    @app.get("/v1/artifacts/{artifact_id}/download")
    def download_artifact(request: Request, artifact_id: uuid.UUID):
        with Session(app.state.engine) as session:
            actor = _actor(request, session)
            artifact = session.get(Artifact, artifact_id)
            if artifact is None:
                raise ServiceError(404, "ARTIFACT_NOT_FOUND", "Artifact not found")
            attempt = session.get(Attempt, artifact.attempt_id)
            job = session.get(Job, attempt.job_id)
            if job.workspace_id != actor.workspace_id or job.authoritative_attempt_id != attempt.id:
                raise ServiceError(404, "ARTIFACT_NOT_FOUND", "Artifact not found")
            now = session.scalar(select(func.clock_timestamp()))
            if artifact.state == "EXPIRED" or (artifact.expires_at and artifact.expires_at <= now) or (
                job.finished_at and job.finished_at + timedelta(days=7) <= now
            ):
                raise ServiceError(410, "ARTIFACT_EXPIRED", "Artifact has expired")
            if artifact.state != "COMMITTED":
                raise ServiceError(404, "ARTIFACT_NOT_FOUND", "Artifact not found")
            path = stored_path(app.state.settings.artifact_root, artifact.storage_key)
            if not path.is_file() or path.stat().st_size != artifact.size_bytes or file_sha256(path) != artifact.sha256:
                raise ServiceError(503, "ARTIFACT_UNAVAILABLE", "Published artifact is unavailable")
            return FileResponse(
                path, media_type="application/octet-stream", filename=artifact.name,
                headers={"X-Content-SHA256": artifact.sha256},
            )

    @app.get("/v1/jobs")
    def list_jobs(
        request: Request,
        limit: int = Query(default=50, ge=1, le=100),
        cursor: str | None = None,
        status: str | None = None,
    ):
        with Session(app.state.engine) as session:
            actor = _actor(request, session)
            statement = select(Job).where(Job.workspace_id == actor.workspace_id)
            if status:
                allowed = {"QUEUED", "RUNNING", "RETRY_WAIT", "CANCEL_REQUESTED", "SUCCEEDED", "FAILED", "CANCELLED"}
                if status not in allowed:
                    raise ServiceError(422, "INVALID_STATUS", "Unknown job status")
                statement = statement.where(Job.status == status)
            if cursor:
                timestamp, identifier = _decode_cursor(cursor)
                statement = statement.where(tuple_(Job.created_at, Job.id) < (timestamp, identifier))
            jobs = session.scalars(statement.order_by(Job.created_at.desc(), Job.id.desc()).limit(limit + 1)).all()
            has_more = len(jobs) > limit
            page = jobs[:limit]
            return {"items": [_job_data(job) for job in page], "next_cursor": _encode_cursor(page[-1]) if has_more else None}

    @app.post("/internal/v1/claims")
    def claim(body: ClaimRequest, authorization: str | None = Header(default=None)):
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                worker = authenticate_worker(session, authorization)
                assignment = claim_job(session, worker, body.claim_request_id)
            return assignment if assignment is not None else Response(status_code=204)

    @app.post("/internal/v1/attempts/{attempt_id}/started")
    def mark_started(attempt_id: uuid.UUID, body: StartedRequest, authorization: str | None = Header(default=None)):
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                worker = authenticate_worker(session, authorization)
                response = started(session, worker, attempt_id, body.fence, body.container_id)
            return response

    @app.post("/internal/v1/attempts/{attempt_id}/complete")
    def mark_complete(attempt_id: uuid.UUID, body: CompleteRequest, authorization: str | None = Header(default=None)):
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                worker = authenticate_worker(session, authorization)
                response = complete(session, worker, attempt_id, body.model_dump(), app.state.settings.artifact_root)
            return response

    @app.put("/internal/v1/attempts/{attempt_id}/artifacts/{name}")
    async def upload_artifact(
        request: Request, attempt_id: uuid.UUID, name: str,
        x_attempt_fence: int = Header(alias="X-Attempt-Fence"),
        x_content_sha256: str = Header(alias="X-Content-SHA256"),
        authorization: str | None = Header(default=None),
    ):
        if x_attempt_fence < 1 or not re.fullmatch(r"[0-9a-f]{64}", x_content_sha256):
            raise ServiceError(422, "INVALID_ARTIFACT", "Artifact fence or checksum is invalid")
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                worker = authenticate_worker(session, authorization)
                max_bytes = artifact_upload_limit(session, worker, attempt_id, x_attempt_fence, name)

        root = Path(app.state.settings.artifact_root)
        temporary_path = None
        try:
            root.mkdir(parents=True, exist_ok=True)
            digest = hashlib.sha256()
            size_bytes = 0
            with tempfile.NamedTemporaryFile(dir=root, prefix=".upload-", delete=False) as temporary:
                temporary_path = Path(temporary.name)
                async for chunk in request.stream():
                    size_bytes += len(chunk)
                    if size_bytes > max_bytes:
                        raise ServiceError(413, "UPLOAD_LIMIT_EXCEEDED", "Artifact exceeds its upload limit")
                    digest.update(chunk)
                    temporary.write(chunk)
                temporary.flush()
                os.fsync(temporary.fileno())
            if digest.hexdigest() != x_content_sha256:
                raise ServiceError(422, "CHECKSUM_MISMATCH", "Artifact checksum does not match uploaded bytes")
            key = publish_file(root, temporary_path, attempt_id, x_content_sha256)
            temporary_path = None
            with Session(app.state.engine, expire_on_commit=False) as session:
                with session.begin():
                    worker = authenticate_worker(session, authorization)
                    staged = stage_artifact(
                        session, worker, attempt_id, x_attempt_fence, name, key, size_bytes, x_content_sha256
                    )
            return staged
        except OSError as error:
            status = 507 if error.errno == errno.ENOSPC else 503
            code = "ARTIFACT_STORAGE_FULL" if status == 507 else "ARTIFACT_STORAGE_UNAVAILABLE"
            raise ServiceError(status, code, "Artifact storage is unavailable") from error
        finally:
            if temporary_path is not None:
                try:
                    temporary_path.unlink(missing_ok=True)
                except OSError:
                    pass

    @app.put("/internal/v1/attempts/{attempt_id}/logs/{sequence}")
    async def upload_log(
        request: Request, attempt_id: uuid.UUID, sequence: int,
        x_attempt_fence: int = Header(alias="X-Attempt-Fence"),
        x_log_stream: str = Header(alias="X-Log-Stream"),
        x_content_sha256: str = Header(alias="X-Content-SHA256"),
        authorization: str | None = Header(default=None),
    ):
        if x_attempt_fence < 1 or not re.fullmatch(r"[0-9a-f]{64}", x_content_sha256):
            raise ServiceError(422, "INVALID_LOG_CHUNK", "Log fence or checksum is invalid")
        payload = bytearray()
        async for chunk in request.stream():
            payload.extend(chunk)
            if len(payload) > MAX_LOG_CHUNK_BYTES:
                raise ServiceError(413, "LOG_CHUNK_TOO_LARGE", "Log chunk exceeds 16 KiB")
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                worker = authenticate_worker(session, authorization)
                result = append_log(
                    session, worker, attempt_id, x_attempt_fence,
                    sequence, x_log_stream, bytes(payload), x_content_sha256,
                )
            return result

    @app.post("/internal/v1/attempts/{attempt_id}/logs/truncated")
    def truncate_logs(attempt_id: uuid.UUID, body: HeartbeatRequest, authorization: str | None = Header(default=None)):
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                worker = authenticate_worker(session, authorization)
                result = mark_logs_truncated(session, worker, attempt_id, body.fence)
            return result

    @app.post("/internal/v1/attempts/{attempt_id}/heartbeat")
    def renew_lease(attempt_id: uuid.UUID, body: HeartbeatRequest, authorization: str | None = Header(default=None)):
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                worker = authenticate_worker(session, authorization)
                response = heartbeat(session, worker, attempt_id, body.fence)
            return response

    @app.post("/internal/v1/attempts/{attempt_id}/cancelled")
    def mark_cancelled(attempt_id: uuid.UUID, body: CancelledRequest, authorization: str | None = Header(default=None)):
        with Session(app.state.engine, expire_on_commit=False) as session:
            with session.begin():
                worker = authenticate_worker(session, authorization)
                response = acknowledge_cancelled(
                    session, worker, attempt_id, body.fence, body.cleanup_confirmed
                )
            return response

    return app
