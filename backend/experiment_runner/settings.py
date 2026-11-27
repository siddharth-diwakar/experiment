"""Runtime settings. Deployment secrets are read from the environment."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str
    demo_mode: bool = False

    @classmethod
    def from_environment(cls) -> "Settings":
        database_url = os.environ.get("EXPERIMENT_RUNNER_DATABASE_URL")
        if not database_url:
            raise RuntimeError("EXPERIMENT_RUNNER_DATABASE_URL is required")
        demo_value = os.environ.get("EXPERIMENT_RUNNER_DEMO_MODE", "false").lower()
        if demo_value not in {"true", "false"}:
            raise RuntimeError("EXPERIMENT_RUNNER_DEMO_MODE must be true or false")
        return cls(database_url=database_url, demo_mode=demo_value == "true")
