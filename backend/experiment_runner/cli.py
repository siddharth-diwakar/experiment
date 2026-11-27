"""Local operator commands for the first backend slice."""

import argparse
import json
import re
from pathlib import Path

from jsonschema import Draft202012Validator
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from .models import User, WorkloadVersion, Workspace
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("init-demo", help="Create the fixed loopback-only demo identity")
    register = subparsers.add_parser("register-workload", help="Register an immutable approved workload")
    register.add_argument("--definition", required=True, type=Path)
    register.add_argument("--image-digest", required=True)
    args = parser.parse_args()

    engine = create_engine(Settings.from_environment().database_url, pool_pre_ping=True)
    with Session(engine) as session, session.begin():
        if args.command == "init-demo":
            user = init_demo(session)
            print(f"demo user: {user.id}")
        else:
            definition = json.loads(args.definition.read_text(encoding="utf-8"))
            version = register_workload(session, definition, args.image_digest)
            print(f"workload version: {version.id}")


if __name__ == "__main__":
    main()
