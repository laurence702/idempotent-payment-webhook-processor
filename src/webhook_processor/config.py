"""Typed settings. Every tunable lives here and in .env.example, nowhere else.

Bad configuration fails at startup with a message that never echoes a secret value.
"""

from functools import lru_cache
from typing import Annotated, Literal

from pydantic import Field, SecretStr, ValidationError, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

MIN_SECRET_LENGTH = 32
# Connections reserved for migrations, psql, the relay and the worker; the API pool must
# leave this much of Postgres max_connections free.
CONNECTION_HEADROOM = 10


class ConfigError(Exception):
    """Invalid configuration. The message lists setting names and problems, never values."""


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str
    # First entry signs new deliveries; the rest are previous secrets still accepted during
    # rotation. NoDecode stops pydantic-settings from trying to parse "a,b" as JSON.
    webhook_secrets: Annotated[list[str], NoDecode]
    signature_tolerance_seconds: int = Field(300, gt=0, le=3600)
    max_body_bytes: int = Field(65_536, gt=0, le=1_048_576)

    db_pool_min: int = Field(2, ge=1)
    db_pool_max: int = Field(20, ge=1)
    postgres_max_connections: int = Field(100, gt=CONNECTION_HEADROOM)
    # How long a request waits for a free pooled connection before the receiver answers 503.
    db_acquire_timeout_seconds: float = Field(2.0, gt=0, le=30)

    aws_endpoint_url: str | None = None  # set for LocalStack, unset on real AWS
    aws_default_region: str = "us-east-1"
    # Unset on real AWS, where boto3's credential chain applies.
    aws_access_key_id: SecretStr | None = None
    aws_secret_access_key: SecretStr | None = None
    queue_name: str
    dlq_name: str
    max_receive_count: int = Field(5, ge=1, le=1000)
    # SQS send_message_batch accepts at most 10 entries per call, so a larger value
    # would only be split again.
    relay_batch_size: int = Field(10, ge=1, le=10)
    # Idle sleep between empty polls; each sleep is jittered to 0.5x to 1.5x of this value.
    relay_poll_interval_seconds: float = Field(0.5, gt=0, le=60)
    # An event still unapplied this long after it was sent is sent again. Keep it well above the
    # time max_receive_count retries take, or healthy events are queued twice (harmless, wasted).
    relay_requeue_after_seconds: int = Field(900, ge=1, le=86_400)
    relay_requeue_check_seconds: float = Field(30.0, gt=0, le=3600)
    # Sends per event, the first included. After that it stays 'received' and is counted as stuck.
    relay_max_publishes: int = Field(5, ge=1, le=100)
    worker_batch_size: int = Field(10, ge=1, le=10)  # receive_message caps at 10
    # Long-poll length. SIGTERM waits at most this long, so keep it well under the stop grace.
    worker_wait_seconds: int = Field(5, ge=0, le=20)
    # A failed message becomes visible again after a full-jitter delay of up to
    # min(cap, base * 2**(receives - 1)) seconds.
    worker_backoff_base_seconds: int = Field(2, ge=1, le=60)
    worker_backoff_cap_seconds: int = Field(60, ge=1, le=900)

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    # Metrics servers, separate from the public app; 0 disables one. Loopback by default: they
    # have no auth, so binding wider (e.g. 0.0.0.0 in a container) is a deliberate choice.
    metrics_host: str = "127.0.0.1"
    receiver_metrics_port: int = Field(9100, ge=0, le=65535)
    relay_metrics_port: int = Field(9101, ge=0, le=65535)
    worker_metrics_port: int = Field(9102, ge=0, le=65535)
    # One get_queue_attributes call per interval refreshes webhook_dlq_depth.
    worker_dlq_check_seconds: float = Field(30.0, gt=0, le=3600)

    @field_validator("webhook_secrets", mode="before")
    @classmethod
    def _split_secrets(cls, value: object) -> object:
        if isinstance(value, str):
            return [part.strip() for part in value.split(",") if part.strip()]
        return value

    @field_validator("webhook_secrets")
    @classmethod
    def _check_secrets(cls, value: list[str]) -> list[str]:
        if not value:
            raise ValueError("at least one secret is required")
        if any(len(secret) < MIN_SECRET_LENGTH for secret in value):
            raise ValueError(f"every secret must be at least {MIN_SECRET_LENGTH} characters")
        return value

    @model_validator(mode="after")
    def _check_pool_budget(self) -> "Settings":
        if self.db_pool_min > self.db_pool_max:
            raise ValueError("db_pool_min must not exceed db_pool_max")
        ceiling = self.postgres_max_connections - CONNECTION_HEADROOM
        if self.db_pool_max > ceiling:
            raise ValueError(
                f"db_pool_max must not exceed postgres_max_connections - {CONNECTION_HEADROOM}"
            )
        return self


def load_settings(env_file: str | None = ".env") -> Settings:
    try:
        return Settings(_env_file=env_file)
    except ValidationError as exc:
        # str(exc) includes the rejected input, which may be a secret: report names only.
        problems = "; ".join(
            f"{'.'.join(str(p) for p in err['loc']) or '<settings>'}: {err['msg']}"
            for err in exc.errors(include_input=False, include_url=False)
        )
        raise ConfigError(f"invalid configuration: {problems}") from None


@lru_cache
def get_settings() -> Settings:
    """Cached so FastAPI's Depends() parses the environment once, not per request.

    Tests override it with ``app.dependency_overrides[get_settings]``.
    """
    return load_settings()
