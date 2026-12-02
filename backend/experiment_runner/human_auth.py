"""Invite-only human identities and expiring API credentials."""

import hashlib
import re
import secrets
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import select
from sqlalchemy.orm import Session

from .models import BrowserSession, User, UserApiToken, Workspace
from .service import ServiceError


TOKEN_PREFIX = "er_user_"
TOKEN_PATTERN = re.compile(r"er_user_[A-Za-z0-9_-]{43}\Z")
SESSION_COOKIE = "er_session"
CSRF_COOKIE = "er_csrf"
SESSION_PATTERN = re.compile(r"er_session_[A-Za-z0-9_-]{43}\Z")
CSRF_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}\Z")
SESSION_DAYS = 7


def create_workspace(session: Session, name: str) -> Workspace:
    if not name or len(name) > 100:
        raise ValueError("workspace name must be 1 to 100 characters")
    if session.scalar(select(Workspace).where(Workspace.name == name)) is not None:
        raise ValueError("workspace name already exists")
    workspace = Workspace(name=name)
    session.add(workspace)
    session.flush()
    return workspace


def invite_user(session: Session, workspace_name: str, github_id: int, name: str, role: str) -> User:
    if not 0 < github_id < 2**63:
        raise ValueError("GitHub numeric ID must be a positive signed 64-bit integer; zero is reserved for demo access")
    if not name or len(name) > 100:
        raise ValueError("display name must be 1 to 100 characters")
    if role not in {"contributor", "operator"}:
        raise ValueError("role must be contributor or operator")
    workspace = session.scalar(select(Workspace).where(Workspace.name == workspace_name))
    if workspace is None:
        raise ValueError(f"workspace {workspace_name!r} does not exist")
    if session.scalar(select(User).where(User.github_numeric_id == github_id)) is not None:
        raise ValueError("GitHub numeric ID is already invited")
    user = User(workspace_id=workspace.id, github_numeric_id=github_id, display_name=name, role=role)
    session.add(user)
    session.flush()
    return user


def issue_token(session: Session, github_id: int, label: str, days: int) -> tuple[UserApiToken, str]:
    if not label or len(label) > 100:
        raise ValueError("token label must be 1 to 100 characters")
    if not 1 <= days <= 365:
        raise ValueError("token lifetime must be 1 to 365 days")
    user = session.scalar(select(User).where(User.github_numeric_id == github_id, User.enabled.is_(True)))
    if user is None or github_id == 0:
        raise ValueError("invited, enabled user not found")
    raw = TOKEN_PREFIX + secrets.token_urlsafe(32)
    token = UserApiToken(
        user_id=user.id, label=label, token_hash=hashlib.sha256(raw.encode("ascii")).hexdigest(),
        expires_at=datetime.now(timezone.utc) + timedelta(days=days),
    )
    session.add(token)
    session.flush()
    return token, raw


def revoke_token(session: Session, token_id: uuid.UUID) -> UserApiToken:
    token = session.get(UserApiToken, token_id)
    if token is None:
        raise ValueError("API token not found")
    if token.revoked_at is None:
        token.revoked_at = datetime.now(timezone.utc)
    return token


def authenticate_user_token(session: Session, authorization: str) -> User:
    scheme, separator, raw = authorization.partition(" ")
    if scheme.lower() != "bearer" or not separator or not TOKEN_PATTERN.fullmatch(raw):
        raise ServiceError(401, "INVALID_USER_TOKEN", "A valid user bearer token is required")
    digest = hashlib.sha256(raw.encode("ascii")).hexdigest()
    record = session.scalar(select(UserApiToken).where(UserApiToken.token_hash == digest))
    if record is None or record.revoked_at is not None or record.expires_at <= datetime.now(timezone.utc):
        raise ServiceError(401, "INVALID_USER_TOKEN", "User token is invalid or expired")
    user = session.get(User, record.user_id)
    if user is None or not user.enabled:
        raise ServiceError(401, "INVALID_USER_TOKEN", "User token is invalid or expired")
    return user


def create_browser_session(session: Session, user: User) -> tuple[BrowserSession, str, str]:
    raw_session = "er_session_" + secrets.token_urlsafe(32)
    raw_csrf = secrets.token_urlsafe(32)
    record = BrowserSession(
        user_id=user.id,
        session_hash=hashlib.sha256(raw_session.encode("ascii")).hexdigest(),
        csrf_hash=hashlib.sha256(raw_csrf.encode("ascii")).hexdigest(),
        expires_at=datetime.now(timezone.utc) + timedelta(days=SESSION_DAYS),
    )
    session.add(record)
    session.flush()
    return record, raw_session, raw_csrf


def authenticate_browser_session(session: Session, raw: str) -> tuple[User, BrowserSession]:
    if not SESSION_PATTERN.fullmatch(raw):
        raise ServiceError(401, "INVALID_SESSION", "Browser session is invalid or expired")
    digest = hashlib.sha256(raw.encode("ascii")).hexdigest()
    record = session.scalar(select(BrowserSession).where(BrowserSession.session_hash == digest))
    if record is None or record.revoked_at is not None or record.expires_at <= datetime.now(timezone.utc):
        raise ServiceError(401, "INVALID_SESSION", "Browser session is invalid or expired")
    user = session.get(User, record.user_id)
    if user is None or not user.enabled:
        raise ServiceError(401, "INVALID_SESSION", "Browser session is invalid or expired")
    return user, record


def validate_browser_csrf(record: BrowserSession, header: str | None, cookie: str | None) -> None:
    if not header or not cookie or not CSRF_PATTERN.fullmatch(header) or not secrets.compare_digest(header, cookie):
        raise ServiceError(403, "CSRF_REQUIRED", "A matching CSRF token is required")
    digest = hashlib.sha256(header.encode("ascii")).hexdigest()
    if not secrets.compare_digest(digest, record.csrf_hash):
        raise ServiceError(403, "CSRF_REQUIRED", "A matching CSRF token is required")


def revoke_browser_session(record: BrowserSession) -> None:
    if record.revoked_at is None:
        record.revoked_at = datetime.now(timezone.utc)
