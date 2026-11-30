"""Durable local storage for attempt-scoped uploaded files."""

import hashlib
import os
import re
import uuid
from pathlib import Path


KEY_PATTERN = re.compile(r"[0-9a-f-]{36}/[0-9a-f]{64}\Z")


def storage_key(attempt_id: uuid.UUID, sha256: str) -> str:
    return f"{attempt_id}/{sha256}"


def stored_path(root: Path, key: str) -> Path:
    if not KEY_PATTERN.fullmatch(key):
        raise ValueError("invalid artifact storage key")
    return root / key


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def publish_file(root: Path, temporary: Path, attempt_id: uuid.UUID, sha256: str) -> str:
    key = storage_key(attempt_id, sha256)
    destination = stored_path(root, key)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        if file_sha256(destination) != sha256:
            raise OSError("stored artifact hash does not match its key")
        temporary.unlink()
        return key
    os.replace(temporary, destination)
    directory_fd = os.open(destination.parent, os.O_RDONLY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    return key
