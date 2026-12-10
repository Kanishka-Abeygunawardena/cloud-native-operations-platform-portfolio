import re
from typing import Literal

from pydantic import SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from cloud_native_operations_platform.managed_sqs import queue_identity


class Settings(BaseSettings):
    database_url: SecretStr
    require_disposable_db: bool = False
    expected_db_system_id: str | None = None
    disposable_db_role: Literal["integration_app", "integration_migrator"] = "integration_app"
    metrics_port: str | None = None
    trace_local: bool = False
    job_queue_transport: Literal["postgres", "sqs-local", "sqs-aws"] = "postgres"
    sqs_run_id: str | None = None
    sqs_aws_region: str | None = None
    sqs_aws_account_id: str | None = None
    sqs_aws_run_id: str | None = None
    sqs_aws_source_url: str | None = None
    sqs_aws_dlq_url: str | None = None

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
    )

    @property
    def metrics_host(self) -> str:
        # Only the guarded Compose mode needs to be reachable from a separate container.
        return "0.0.0.0" if self.require_disposable_db else "127.0.0.1"

    @model_validator(mode="after")
    def validate_disposable_identity(self) -> "Settings":
        if self.trace_local and (not self.require_disposable_db or self.job_queue_transport == "sqs-aws"):
            raise ValueError("Tracing requires the disposable local database profile.")
        system_id = self.expected_db_system_id
        if self.require_disposable_db:
            if (
                not system_id or not system_id.isascii() or not system_id.isdecimal()
                or len(system_id) > 20 or not 0 < int(system_id) < 2**64
            ):
                raise ValueError("Disposable mode requires a valid expected PostgreSQL system identifier.")
        elif system_id is not None:
            raise ValueError("A PostgreSQL system identifier requires disposable mode.")
        elif self.disposable_db_role != "integration_app":
            raise ValueError("The migration role requires disposable mode.")
        if self.job_queue_transport == "sqs-local":
            if (not self.require_disposable_db or self.disposable_db_role != "integration_app"
                    or not self.sqs_run_id or not re.fullmatch(r"prometheus-stack-[0-9a-f]{24}", self.sqs_run_id)):
                raise ValueError("Local SQS requires a verified disposable database and queue run name.")
        elif self.sqs_run_id is not None:
            raise ValueError("The queue run name requires local SQS mode.")
        managed = (self.sqs_aws_region, self.sqs_aws_account_id, self.sqs_aws_run_id,
                   self.sqs_aws_source_url, self.sqs_aws_dlq_url)
        if self.job_queue_transport == "sqs-aws":
            if self.require_disposable_db or not all(managed):
                raise ValueError("Managed SQS requires an explicit, separate deployment identity.")
            endpoint, name = queue_identity(*managed[:3])
            source = f"{endpoint}/{self.sqs_aws_account_id}/{name}"
            if managed[3:] != (source, f"{source}-dlq"):
                raise ValueError("Managed SQS URLs must match the canonical deployment queues.")
        elif any(value is not None for value in managed):
            raise ValueError("Managed queue configuration requires managed SQS mode.")
        return self


settings = Settings()
