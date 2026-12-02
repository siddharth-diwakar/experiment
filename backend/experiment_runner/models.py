"""Durable control-plane records for jobs, workers, and attempts."""

import uuid
from datetime import datetime

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    LargeBinary,
    String,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


JsonValue = JSON().with_variant(JSONB(), "postgresql")


class Base(DeclarativeBase):
    pass


class Workspace(Base):
    __tablename__ = "workspaces"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(100), unique=True, nullable=False)
    max_active_leases: Mapped[int] = mapped_column(Integer, nullable=False, default=4)
    max_waiting_jobs: Mapped[int] = mapped_column(Integer, nullable=False, default=500)
    __table_args__ = (
        CheckConstraint("max_active_leases > 0", name="ck_workspace_active_positive"),
        CheckConstraint("max_waiting_jobs > 0", name="ck_workspace_waiting_positive"),
    )


class User(Base):
    __tablename__ = "users"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("workspaces.id"), nullable=False)
    github_numeric_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)
    display_name: Mapped[str] = mapped_column(String(100), nullable=False)
    role: Mapped[str] = mapped_column(String(20), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    __table_args__ = (CheckConstraint("role IN ('contributor', 'operator')", name="ck_user_role"),)


class UserApiToken(Base):
    __tablename__ = "user_api_tokens"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id"), nullable=False)
    label: Mapped[str] = mapped_column(String(100), nullable=False)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    __table_args__ = (Index("ix_user_api_tokens_user_id", "user_id"),)


class BrowserSession(Base):
    __tablename__ = "browser_sessions"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id"), nullable=False)
    session_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    csrf_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    __table_args__ = (Index("ix_browser_sessions_user_id", "user_id"),)


class WorkloadVersion(Base):
    __tablename__ = "workload_versions"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    version: Mapped[str] = mapped_column(String(50), nullable=False)
    description: Mapped[str] = mapped_column(String(500), nullable=False)
    image_repository: Mapped[str] = mapped_column(String(200), nullable=False)
    image_digest: Mapped[str] = mapped_column(String(71), nullable=False)
    command: Mapped[list[str]] = mapped_column(JsonValue, nullable=False)
    input_schema: Mapped[dict] = mapped_column(JsonValue, nullable=False)
    result_schema: Mapped[dict] = mapped_column(JsonValue, nullable=False)
    resource_profile: Mapped[dict] = mapped_column(JsonValue, nullable=False)
    supported_platforms: Mapped[list[str]] = mapped_column(JsonValue, nullable=False)
    artifacts: Mapped[dict] = mapped_column(JsonValue, nullable=False)
    execution_policy: Mapped[dict] = mapped_column(JsonValue, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    __table_args__ = (UniqueConstraint("name", "version", name="uq_workload_name_version"),)


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("workspaces.id"), nullable=False)
    owner_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id"), nullable=False)
    workload_version_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("workload_versions.id"), nullable=False)
    resolved_parameters: Mapped[dict] = mapped_column(JsonValue, nullable=False)
    resolved_limits: Mapped[dict] = mapped_column(JsonValue, nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="QUEUED")
    label: Mapped[str | None] = mapped_column(String(128))
    group_id: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    current_attempt_id: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    ready_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    cancellation_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    cancellation_deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    authoritative_attempt_id: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    failure_code: Mapped[str | None] = mapped_column(String(50))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    parent_job_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("jobs.id"))
    workload_version: Mapped[WorkloadVersion] = relationship()
    __table_args__ = (
        ForeignKeyConstraint(
            ["id", "current_attempt_id"], ["attempts.job_id", "attempts.id"],
            name="fk_jobs_current_attempt", use_alter=True,
        ),
        ForeignKeyConstraint(
            ["id", "authoritative_attempt_id"], ["attempts.job_id", "attempts.id"],
            name="fk_jobs_authoritative_attempt", use_alter=True,
        ),
        CheckConstraint("attempt_count >= 0 AND max_attempts > 0", name="ck_job_attempt_budget"),
        CheckConstraint(
            "status IN ('QUEUED','RUNNING','RETRY_WAIT','CANCEL_REQUESTED','SUCCEEDED','FAILED','CANCELLED')",
            name="ck_job_status",
        ),
        Index(
            "ix_jobs_ready", "ready_at", "created_at", "id",
            postgresql_where=text("status IN ('QUEUED','RETRY_WAIT')"),
        ),
        Index("ix_jobs_workspace_created", "workspace_id", "created_at", "id"),
    )


class SubmissionKey(Base):
    __tablename__ = "submission_keys"

    workspace_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("workspaces.id"), primary_key=True)
    actor_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id"), primary_key=True)
    operation: Mapped[str] = mapped_column(String(30), primary_key=True)
    key: Mapped[str] = mapped_column(String(128), primary_key=True)
    canonical_request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("jobs.id"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class JobEvent(Base):
    __tablename__ = "job_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("jobs.id"), nullable=False)
    attempt_id: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    event_type: Mapped[str] = mapped_column(String(50), nullable=False)
    safe_details: Mapped[dict] = mapped_column(JsonValue, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    __table_args__ = (Index("ix_job_events_job_id_id", "job_id", "id"),)


class Worker(Base):
    __tablename__ = "workers"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("workspaces.id"), nullable=False)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    credential_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    supported_versions: Mapped[list[str]] = mapped_column(JsonValue, nullable=False)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    __table_args__ = (UniqueConstraint("workspace_id", "name", name="uq_worker_workspace_name"),)


class Attempt(Base):
    __tablename__ = "attempts"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("jobs.id"), nullable=False)
    attempt_no: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("workers.id"), nullable=False)
    claim_request_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    phase: Mapped[str] = mapped_column(String(20), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    lease_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    attempt_deadline_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    container_id: Mapped[str | None] = mapped_column(String(64))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    exit_code: Mapped[int | None] = mapped_column(Integer)
    error_code: Mapped[str | None] = mapped_column(String(50))
    completion_manifest_hash: Mapped[str | None] = mapped_column(String(64))
    cleanup_confirmed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    logs_truncated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    __table_args__ = (
        UniqueConstraint("job_id", "id", name="uq_attempt_job_id"),
        UniqueConstraint("job_id", "attempt_no", name="uq_attempt_job_number"),
        UniqueConstraint("worker_id", "claim_request_id", name="uq_attempt_worker_claim"),
        CheckConstraint("attempt_no > 0", name="ck_attempt_no_positive"),
        CheckConstraint("status IN ('ACTIVE','SUCCEEDED','FAILED','LOST','CANCELLED')", name="ck_attempt_status"),
        CheckConstraint("phase IN ('STARTING','EXECUTING','PUBLISHING')", name="ck_attempt_phase"),
        Index("ix_attempts_active_lease_expiry", "lease_expires_at", postgresql_where=text("status = 'ACTIVE'")),
    )


class JobResult(Base):
    __tablename__ = "job_results"

    job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("jobs.id"), primary_key=True)
    attempt_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    validated_metrics: Mapped[dict] = mapped_column(JsonValue, nullable=False)
    manifest_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    committed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    __table_args__ = (
        ForeignKeyConstraint(
            ["job_id", "attempt_id"], ["attempts.job_id", "attempts.id"],
            name="fk_job_results_attempt",
        ),
    )


class Artifact(Base):
    __tablename__ = "artifacts"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    attempt_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("attempts.id"), nullable=False)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    storage_key: Mapped[str] = mapped_column(String(180), nullable=False)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    state: Mapped[str] = mapped_column(String(20), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        UniqueConstraint("attempt_id", "name", name="uq_artifact_attempt_name"),
        CheckConstraint("size_bytes >= 0", name="ck_artifact_size_nonnegative"),
        CheckConstraint("state IN ('STAGED','COMMITTED','EXPIRED')", name="ck_artifact_state"),
    )


class LogChunk(Base):
    __tablename__ = "log_chunks"

    attempt_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("attempts.id"), primary_key=True)
    sequence: Mapped[int] = mapped_column(Integer, primary_key=True)
    stream: Mapped[str] = mapped_column(String(6), nullable=False)
    payload: Mapped[bytes | None] = mapped_column(LargeBinary)
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    expired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        CheckConstraint("sequence > 0", name="ck_log_sequence_positive"),
        CheckConstraint("stream IN ('stdout','stderr')", name="ck_log_stream"),
        CheckConstraint("size_bytes >= 0 AND size_bytes <= 16384", name="ck_log_chunk_size"),
    )
