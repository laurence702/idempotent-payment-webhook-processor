"""S1: typed settings. Every tunable lives here and in .env.example, nowhere else."""

# TODO(you, S1) -- pydantic-settings, v2 API.
#
# class Settings(BaseSettings):
#     model_config = SettingsConfigDict(env_file=".env", extra="ignore")
#
#     database_url: str
#     webhook_secrets: list[str]         # first = current, rest = previous (rotation).
#                                        # DECISION: env gives a comma string. Parse it with a
#                                        # field_validator(mode="before") or a NoDecode annotation;
#                                        # pydantic-settings tries JSON for list fields by default,
#                                        # which will break on "a,b". Find out and handle it.
#     signature_tolerance_seconds: int = 300
#     max_body_bytes: int = 65_536
#     db_pool_min: int = 2
#     db_pool_max: int = 20
#     aws_endpoint_url: str | None       # set for LocalStack, None on real AWS
#     queue_name: str
#     dlq_name: str
#     max_receive_count: int = 5
#     relay_batch_size: int = 10         # SQS send_message_batch caps at 10 entries. Why does
#                                        # a bigger number here buy nothing?
#
# @lru_cache
# def get_settings() -> Settings: ...   # cached so FastAPI Depends() does not re-parse env per request
#
# Validation you must add (fail at startup, not at 3am):
#   - webhook_secrets non-empty and each >= 32 chars
#   - db_pool_max <= the Postgres max_connections budget you wrote in the ADR
#   - relay_batch_size between 1 and 10
