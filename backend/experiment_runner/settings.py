"""Runtime settings. Deployment secrets are read from the environment."""

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


@dataclass(frozen=True)
class Settings:
    database_url: str
    demo_mode: bool = False
    artifact_root: Path = Path("run-output/artifacts")
    public_base_url: str | None = None
    github_client_id: str | None = None
    github_client_secret: str | None = None
    oauth_state_secret: str | None = None

    def __post_init__(self) -> None:
        oauth_values = (self.public_base_url, self.github_client_id, self.github_client_secret, self.oauth_state_secret)
        if any(value is not None for value in oauth_values) and not all(oauth_values):
            raise RuntimeError("GitHub OAuth requires public URL, client ID, client secret, and state secret")
        if self.oauth_state_secret and len(self.oauth_state_secret) < 32:
            raise RuntimeError("OAuth state secret must be at least 32 characters")
        if self.public_base_url:
            url = urlsplit(self.public_base_url)
            local = url.hostname in {"localhost", "127.0.0.1", "::1"}
            if (url.scheme != "https" and not (url.scheme == "http" and local)) or not url.netloc or (
                url.username or url.password or url.path not in {"", "/"} or url.query or url.fragment
            ):
                raise RuntimeError("Public base URL must be an HTTPS origin or a localhost HTTP origin")
            if self.demo_mode and not local:
                raise RuntimeError("Demo mode cannot use a nonlocal public URL")

    @classmethod
    def from_environment(cls) -> "Settings":
        database_url = os.environ.get("EXPERIMENT_RUNNER_DATABASE_URL")
        if not database_url:
            raise RuntimeError("EXPERIMENT_RUNNER_DATABASE_URL is required")
        demo_value = os.environ.get("EXPERIMENT_RUNNER_DEMO_MODE", "false").lower()
        if demo_value not in {"true", "false"}:
            raise RuntimeError("EXPERIMENT_RUNNER_DEMO_MODE must be true or false")
        artifact_root = Path(os.environ.get("EXPERIMENT_RUNNER_ARTIFACT_ROOT", "run-output/artifacts")).resolve()
        return cls(
            database_url=database_url, demo_mode=demo_value == "true", artifact_root=artifact_root,
            public_base_url=os.environ.get("EXPERIMENT_RUNNER_PUBLIC_BASE_URL"),
            github_client_id=os.environ.get("EXPERIMENT_RUNNER_GITHUB_CLIENT_ID"),
            github_client_secret=os.environ.get("EXPERIMENT_RUNNER_GITHUB_CLIENT_SECRET"),
            oauth_state_secret=os.environ.get("EXPERIMENT_RUNNER_OAUTH_STATE_SECRET"),
        )
