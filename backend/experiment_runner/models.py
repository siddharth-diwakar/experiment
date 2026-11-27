"""Durable control-plane records for submissions and future attempts."""

import uuid
from datetime import datetime

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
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
    authoritative_attempt_id: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    parent_job_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("jobs.id"))
    workload_version: Mapped[WorkloadVersion] = relationship()
    __table_args__ = (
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
