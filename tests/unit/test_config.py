import pytest

from webhook_processor.config import ConfigError, load_settings

SECRET_A = "a" * 32
SECRET_B = "b" * 40
VALID = {
    "DATABASE_URL": "postgresql://user:<pw>@localhost:5432/db",
    "WEBHOOK_SECRETS": SECRET_A,
    "QUEUE_NAME": "payment-events",
    "DLQ_NAME": "payment-events-dlq",
}
ALL_KEYS = [
    *VALID,
    "SIGNATURE_TOLERANCE_SECONDS",
    "MAX_BODY_BYTES",
    "DB_POOL_MIN",
    "DB_POOL_MAX",
    "DB_ACQUIRE_TIMEOUT_SECONDS",
    "POSTGRES_MAX_CONNECTIONS",
    "AWS_ENDPOINT_URL",
    "MAX_RECEIVE_COUNT",
    "RELAY_BATCH_SIZE",
]


@pytest.fixture
def env(monkeypatch):
    """Start from a clean environment; return a setter for the keys a test cares about."""
    for key in ALL_KEYS:
        monkeypatch.delenv(key, raising=False)

    def apply(**overrides):
        for key, value in {**VALID, **overrides}.items():
            monkeypatch.setenv(key, str(value))

    return apply


def test_valid_settings_load_with_defaults(env):
    env()
    settings = load_settings(env_file=None)
    assert settings.webhook_secrets == [SECRET_A]
    assert settings.signature_tolerance_seconds == 300
    assert settings.relay_batch_size == 10
    assert settings.aws_endpoint_url is None


def test_comma_separated_secrets_are_split_for_rotation(env):
    env(WEBHOOK_SECRETS=f"{SECRET_A}, {SECRET_B} ,")
    assert load_settings(env_file=None).webhook_secrets == [SECRET_A, SECRET_B]


def test_missing_required_setting_fails_by_name(env, monkeypatch):
    env()
    monkeypatch.delenv("DATABASE_URL")
    with pytest.raises(ConfigError, match="database_url"):
        load_settings(env_file=None)


@pytest.mark.parametrize("value", ["", " , ", "short"])
def test_empty_or_short_secret_is_rejected(env, value):
    env(WEBHOOK_SECRETS=value)
    with pytest.raises(ConfigError, match="webhook_secrets"):
        load_settings(env_file=None)


def test_rejected_secret_value_is_never_echoed(env):
    leaked = "do-not-print-me"
    env(WEBHOOK_SECRETS=leaked)
    with pytest.raises(ConfigError) as info:
        load_settings(env_file=None)
    assert leaked not in str(info.value)


@pytest.mark.parametrize("size", [0, 11, -1])
def test_relay_batch_size_must_fit_one_sqs_batch(env, size):
    env(RELAY_BATCH_SIZE=size)
    with pytest.raises(ConfigError, match="relay_batch_size"):
        load_settings(env_file=None)


def test_pool_min_above_max_is_rejected(env):
    env(DB_POOL_MIN=30, DB_POOL_MAX=20)
    with pytest.raises(ConfigError, match="db_pool_min"):
        load_settings(env_file=None)


def test_pool_max_must_leave_headroom_under_postgres_limit(env):
    env(POSTGRES_MAX_CONNECTIONS=100, DB_POOL_MAX=95)
    with pytest.raises(ConfigError, match="db_pool_max"):
        load_settings(env_file=None)


def test_pool_max_at_the_ceiling_is_accepted(env):
    env(POSTGRES_MAX_CONNECTIONS=100, DB_POOL_MAX=90)
    assert load_settings(env_file=None).db_pool_max == 90


def test_extra_environment_variables_are_ignored(env, monkeypatch):
    env()
    monkeypatch.setenv("POSTGRES_PASSWORD", "unrelated")
    load_settings(env_file=None)


def test_acquire_timeout_defaults_to_two_seconds(env):
    env()
    assert load_settings(env_file=None).db_acquire_timeout_seconds == 2.0


@pytest.mark.parametrize("value", [0, -1, 31])
def test_acquire_timeout_must_be_positive_and_bounded(env, value):
    env(DB_ACQUIRE_TIMEOUT_SECONDS=value)
    with pytest.raises(ConfigError, match="db_acquire_timeout_seconds"):
        load_settings(env_file=None)
