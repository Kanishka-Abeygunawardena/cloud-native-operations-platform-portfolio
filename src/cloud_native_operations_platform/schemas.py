from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict


class JobCreate(BaseModel):
    payload: dict[str, Any]


class JobRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    status: str
    payload: dict[str, Any]
    created_at: datetime
    updated_at: datetime


class JobHistoryRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    event_id: int
    job_id: int
    occurred_at: datetime
    event_type: str
    from_status: str | None
    to_status: str
    attempt: int
    transport: str
    generation: int
    reason: str | None


class JobHistoryPage(BaseModel):
    events: list[JobHistoryRead]
    next_after: int | None
