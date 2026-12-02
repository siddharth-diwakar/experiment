"""Submission rules shared by the API and later CLI clients."""

import copy
import hashlib
import json
import uuid
from datetime import timedelta

from jsonschema import Draft202012Validator
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from .models import Job, JobEvent, SubmissionKey, User, WorkloadVersion, Workspace


class ServiceError(Exception):
    def __init__(
        self, status_code: int, code: str, message: str, field_errors: dict[str, str] | None = None
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.field_errors = field_errors


def set_submission_key_expiry(session: Session, job_id: uuid.UUID, finished_at) -> None:
    session.execute(
        update(SubmissionKey).where(SubmissionKey.job_id == job_id)
        .values(expires_at=finished_at + timedelta(days=30))
    )


def _fill_defaults(value: object, schema: dict) -> object:
    if schema.get("type") == "object" and isinstance(value, dict):
        result = copy.deepcopy(value)
        for name, child_schema in schema.get("properties", {}).items():
            if name not in result and "default" in child_schema:
                result[name] = copy.deepcopy(child_schema["default"])
            if name in result:
                result[name] = _fill_defaults(result[name], child_schema)
        return result
    if schema.get("type") == "integer" and isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def resolve_parameters(schema: dict, supplied: dict) -> dict:
    resolved = _fill_defaults(supplied, schema)
    errors = sorted(Draft202012Validator(schema).iter_errors(resolved), key=lambda error: str(error.path))
    if errors:
        fields = {"parameters" + "".join(f".{part}" for part in error.path): error.message for error in errors}
        raise ServiceError(422, "INVALID_PARAMETERS", "Parameters do not match the workload schema", fields)
    if not isinstance(resolved, dict):
        raise ServiceError(422, "INVALID_PARAMETERS", "Parameters must be an object")
    return resolved


def _canonical_hash(version_id: uuid.UUID, parameters: dict, label: str | None, group_id: uuid.UUID | None) -> str:
    effective = {
        "workload_version_id": str(version_id),
        "parameters": parameters,
        "label": label,
        "group_id": str(group_id) if group_id else None,
    }
    try:
        encoded = json.dumps(effective, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    except (ValueError, TypeError) as error:
        raise ServiceError(422, "INVALID_PARAMETERS", "Parameters must contain finite JSON values") from error
    return hashlib.sha256(encoded).hexdigest()


def submit_job(session: Session, actor: User, request: dict, key: str) -> tuple[Job, bool]:
    """Create or replay a job inside the caller's transaction."""
    if not key or len(key) > 128:
        raise ServiceError(422, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be 1 to 128 characters")
    workspace = session.execute(
        select(Workspace).where(Workspace.id == actor.workspace_id).with_for_update()
    ).scalar_one()

    mapping = session.get(SubmissionKey, (workspace.id, actor.id, "submit", key))
    if mapping:
        job = session.get(Job, mapping.job_id)
        version = session.get(WorkloadVersion, job.workload_version_id)
        if (version.name, version.version) != (request["workload"]["name"], request["workload"]["version"]):
            raise ServiceError(409, "IDEMPOTENCY_CONFLICT", "Key was used for a different request")
        parameters = resolve_parameters(version.input_schema, request["parameters"])
        digest = _canonical_hash(version.id, parameters, request.get("label"), request.get("group_id"))
        if digest != mapping.canonical_request_hash:
            raise ServiceError(409, "IDEMPOTENCY_CONFLICT", "Key was used for a different request")
        return job, True

    version = session.execute(
        select(WorkloadVersion).where(
            WorkloadVersion.name == request["workload"]["name"],
            WorkloadVersion.version == request["workload"]["version"],
            WorkloadVersion.enabled.is_(True),
        )
    ).scalar_one_or_none()
    if version is None:
        raise ServiceError(404, "WORKLOAD_NOT_FOUND", "This workload version is unavailable")
    parameters = resolve_parameters(version.input_schema, request["parameters"])
    digest = _canonical_hash(version.id, parameters, request.get("label"), request.get("group_id"))
    waiting = session.scalar(
        select(func.count()).select_from(Job).where(
            Job.workspace_id == workspace.id, Job.status.in_(["QUEUED", "RETRY_WAIT"])
        )
    )
    if waiting >= workspace.max_waiting_jobs:
        raise ServiceError(429, "QUEUE_FULL", "The workspace queue is full")

    job = Job(
        workspace_id=workspace.id,
        owner_id=actor.id,
        workload_version_id=version.id,
        resolved_parameters=parameters,
        resolved_limits=copy.deepcopy(version.resource_profile),
        label=request.get("label"),
        group_id=request.get("group_id"),
    )
    session.add(job)
    session.flush()
    session.add(
        SubmissionKey(
            workspace_id=workspace.id,
            actor_id=actor.id,
            operation="submit",
            key=key,
            canonical_request_hash=digest,
            job_id=job.id,
        )
    )
    session.add(JobEvent(job_id=job.id, event_type="SUBMITTED", safe_details={}))
    session.flush()
    return job, False
