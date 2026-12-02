"""Local operator commands for the first backend slice."""

import argparse
import hashlib
import json
import re
import secrets
import uuid
from pathlib import Path

from jsonschema import Draft202012Validator
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from .models import User, Worker, WorkloadVersion, Workspace
from .human_auth import create_workspace, invite_user, issue_token, revoke_token
from .settings import Settings


DIGEST_PATTERN = re.compile(r"sha256:[0-9a-f]{64}\Z")


def register_workload(session: Session, definition: dict, image_digest: str) -> WorkloadVersion:
    if not DIGEST_PATTERN.fullmatch(image_digest):
        raise ValueError("image digest must be sha256: followed by 64 lowercase hex digits")
    for name in (
        "name", "version", "description", "image_repository", "command", "input_schema", "result_schema",
        "resource_limits", "supported_platforms", "artifacts", "execution",
    ):
        if name not in definition:
            raise ValueError(f"workload definition is missing {name}")
    Draft202012Validator.check_schema(definition["input_schema"])
    Draft202012Validator.check_schema(definition["result_schema"])
    if not isinstance(definition["command"], list) or not all(isinstance(x, str) for x in definition["command"]):
        raise ValueError("workload command must be a fixed argument array")

    snapshot = {
        "description": definition["description"],
        "image_repository": definition["image_repository"],
        "image_digest": image_digest,
        "command": definition["command"],
        "input_schema": definition["input_schema"],
        "result_schema": definition["result_schema"],
        "resource_profile": definition["resource_limits"],
        "supported_platforms": definition["supported_platforms"],
        "artifacts": definition["artifacts"],
        "execution_policy": definition["execution"],
    }
    existing = session.scalar(
        select(WorkloadVersion).where(
            WorkloadVersion.name == definition["name"], WorkloadVersion.version == definition["version"]
        )
    )
    if existing:
        if any(getattr(existing, name) != value for name, value in snapshot.items()):
            raise ValueError("workload version already exists with different immutable fields")
        return existing
    version = WorkloadVersion(name=definition["name"], version=definition["version"], **snapshot)
    session.add(version)
    session.flush()
    return version


def init_demo(session: Session) -> User:
    user = session.scalar(select(User).where(User.github_numeric_id == 0))
    if user:
        return user
    workspace = session.scalar(select(Workspace).where(Workspace.name == "demo"))
    if workspace is None:
        workspace = Workspace(name="demo")
        session.add(workspace)
        session.flush()
    user = User(workspace_id=workspace.id, github_numeric_id=0, display_name="Local demo operator", role="operator")
    session.add(user)
    session.flush()
    return user


def register_worker(session: Session, workspace_name: str, name: str, workload_ref: str) -> tuple[Worker, str]:
    workspace = session.scalar(select(Workspace).where(Workspace.name == workspace_name))
    if workspace is None:
        raise ValueError(f"workspace {workspace_name!r} does not exist")
    if not name or len(name) > 100:
        raise ValueError("worker name must be 1 to 100 characters")
    if ":" not in workload_ref:
        raise ValueError("workload must be NAME:VERSION")
    workload_name, version_name = workload_ref.rsplit(":", 1)
    version = session.scalar(
        select(WorkloadVersion).where(
            WorkloadVersion.name == workload_name, WorkloadVersion.version == version_name
        )
    )
    if version is None:
        raise ValueError("workload version is not registered")
    if session.scalar(select(Worker).where(Worker.workspace_id == workspace.id, Worker.name == name)):
        raise ValueError("worker name already exists; credentials cannot be shown again")
    token = secrets.token_urlsafe(32)
    worker = Worker(
        workspace_id=workspace.id,
        name=name,
        credential_hash=hashlib.sha256(token.encode()).hexdigest(),
        supported_versions=[str(version.id)],
    )
    session.add(worker)
    session.flush()
    return worker, token


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("init-demo", help="Create the fixed loopback-only demo identity")
    register = subparsers.add_parser("register-workload", help="Register an immutable approved workload")
    register.add_argument("--definition", required=True, type=Path)
    register.add_argument("--image-digest", required=True)
    worker_parser = subparsers.add_parser("register-worker", help="Register a host worker; show its secret once")
    worker_parser.add_argument("--workspace", default="demo")
    worker_parser.add_argument("--name", required=True)
    worker_parser.add_argument("--workload", required=True, help="NAME:VERSION")
    workspace_parser = subparsers.add_parser("create-workspace", help="Create a workspace for invited users")
    workspace_parser.add_argument("--name", required=True)
    invite_parser = subparsers.add_parser("invite-user", help="Add an invited human identity")
    invite_parser.add_argument("--workspace", default="demo")
    invite_parser.add_argument("--github-id", type=int, required=True)
    invite_parser.add_argument("--name", required=True)
    invite_parser.add_argument("--role", choices=["contributor", "operator"], default="contributor")
    token_parser = subparsers.add_parser("issue-token", help="Issue an expiring user API credential")
    token_parser.add_argument("--github-id", type=int, required=True)
    token_parser.add_argument("--label", required=True)
    token_parser.add_argument("--days", type=int, default=30)
    revoke_parser = subparsers.add_parser("revoke-token", help="Revoke a user API credential by ID")
    revoke_parser.add_argument("--id", type=uuid.UUID, required=True)
    args = parser.parse_args()

    engine = create_engine(Settings.from_environment().database_url, pool_pre_ping=True)
    with Session(engine) as session, session.begin():
        if args.command == "init-demo":
            user = init_demo(session)
            print(f"demo user: {user.id}")
        elif args.command == "register-workload":
            definition = json.loads(args.definition.read_text(encoding="utf-8"))
            version = register_workload(session, definition, args.image_digest)
            print(f"workload version: {version.id}")
        elif args.command == "register-worker":
            worker, token = register_worker(session, args.workspace, args.name, args.workload)
            print(f"worker id: {worker.id}")
            print(f"worker credential (shown once): {token}")
        elif args.command == "create-workspace":
            workspace = create_workspace(session, args.name)
            print(f"workspace: {workspace.id}")
        elif args.command == "invite-user":
            user = invite_user(session, args.workspace, args.github_id, args.name, args.role)
            print(f"invited user: {user.id}")
        elif args.command == "issue-token":
            token, raw = issue_token(session, args.github_id, args.label, args.days)
            print(f"user API token id: {token.id}")
            print(f"expires at: {token.expires_at.isoformat()}")
            print(f"user API credential (shown once): {raw}")
        else:
            token = revoke_token(session, args.id)
            print(f"revoked user API token: {token.id}")


if __name__ == "__main__":
    main()
