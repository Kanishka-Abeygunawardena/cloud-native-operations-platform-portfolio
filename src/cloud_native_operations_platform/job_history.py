from sqlalchemy import insert
from sqlalchemy.orm import Session

from cloud_native_operations_platform.models import JobHistory


FAILURE_REASONS = {
    "handler_error", "permanent_handler_error", "payload_too_large", "unsupported_payload", "lease_expired",
}


def record_event(
    session: Session, job_id: int, event_type: str, from_status: str | None, to_status: str,
    attempt: int, transport: str, generation: int, *, reason: str | None = None,
) -> None:
    # The caller owns the job transaction. Workers need INSERT without SELECT or RETURNING.
    session.execute(insert(JobHistory.__table__).inline().values(
        job_id=job_id, event_type=event_type, from_status=from_status, to_status=to_status,
        attempt=attempt, transport=transport, generation=generation,
        reason=reason if reason is None or reason in FAILURE_REASONS else "handler_error",
    ))
