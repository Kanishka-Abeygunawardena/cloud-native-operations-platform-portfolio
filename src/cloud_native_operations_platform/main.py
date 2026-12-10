import logging
import os
import re
from contextlib import asynccontextmanager
from datetime import UTC
from hashlib import sha256

from alembic.util import CommandError
from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session
from sqlalchemy import bindparam, select, text
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.exc import SQLAlchemyError

from cloud_native_operations_platform.config import settings
from cloud_native_operations_platform.database import DatabaseIdentityError, get_db, migration_heads
from cloud_native_operations_platform.job_history import record_event
from cloud_native_operations_platform.job_queue import enqueue, set_transaction_limits
from cloud_native_operations_platform.managed_sqs import ecs_environment
from cloud_native_operations_platform.models import Job, JobHistory, JobRequestKey
from cloud_native_operations_platform.observability import ObserveRequests, api_metrics, emit, metrics_listener
from cloud_native_operations_platform.schemas import JobCreate, JobHistoryPage, JobHistoryRead, JobRead
from cloud_native_operations_platform.tracing import current_traceparent, span, trace_runtime


@asynccontextmanager
async def lifespan(_app):
    logging.getLogger("uvicorn.access").disabled = True
    if settings.job_queue_transport == "sqs-aws":
        ecs_environment(os.environ, settings.sqs_aws_region, task_role=False)
    with trace_runtime(settings.trace_local, "api"), metrics_listener(api_metrics.registry, settings.metrics_port,
                          host=settings.metrics_host, component="api"):
        yield


app = FastAPI(title="Cloud-Native Operations Platform", lifespan=lifespan)
app.add_middleware(ObserveRequests)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.exception_handler(SQLAlchemyError)
@app.exception_handler(DatabaseIdentityError)
def database_unavailable(request: Request, _error: Exception) -> JSONResponse:
    emit("api", "database_unavailable", request_id=request.state.request_id)
    return JSONResponse(status_code=503, content={"detail": "Database unavailable."})


@app.get("/ready")
def ready(db: Session = Depends(get_db)) -> dict[str, str]:
    expected = migration_heads()
    revisions = frozenset(db.scalars(text("SELECT version_num FROM public.alembic_version")))
    if not expected or revisions != expected:
        raise HTTPException(status_code=503, detail="Database schema is not ready.")
    return {"status": "ready"}


@app.exception_handler(CommandError)
def migration_config_unavailable(_request: Request, _error: CommandError) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": "Database schema is not ready."})


def stage_job(db: Session, payload: dict) -> Job:
    db_job = Job(payload=payload, traceparent=current_traceparent())
    if settings.job_queue_transport in {"sqs-local", "sqs-aws"}:
        db_job.queue_transport = "sqs"
        db_job.dispatch_generation = 1

    db.add(db_job)
    db.flush()
    db.refresh(db_job)
    return db_job


def request_key(request: Request) -> bytes | None:
    values = request.headers.getlist("idempotency-key")
    if not values:
        return None
    if len(values) != 1 or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", values[0]):
        raise HTTPException(status_code=400, detail="Invalid Idempotency-Key header.")
    return sha256(values[0].encode("ascii")).digest()


def replay_acceptance(db: Session, digest: bytes, payload: dict) -> JobRead | None:
    same_payload = Job.payload == bindparam("submitted_payload", payload, type_=JSONB)
    match = db.execute(
        select(Job, JobRequestKey.accepted_updated_at, same_payload)
        .join(JobRequestKey, JobRequestKey.job_id == Job.id)
        .where(JobRequestKey.key_digest == digest)
    ).one_or_none()
    if match is None:
        return None
    job, accepted_updated_at, same = match
    if not same:
        raise HTTPException(status_code=409, detail="Idempotency key was used with a different payload.")
    return accepted_with_key(job, accepted_updated_at)


def accepted_with_key(job: Job, updated_at) -> JobRead:
    return JobRead(id=job.id, status="pending", payload=job.payload,
                   created_at=job.created_at.astimezone(UTC), updated_at=updated_at.astimezone(UTC))


@app.post(
    "/jobs", response_model=JobRead, status_code=status.HTTP_201_CREATED,
    openapi_extra={"parameters": [{
        "name": "Idempotency-Key", "in": "header", "required": False,
        "schema": {"type": "string", "maxLength": 128},
    }]},
)
def create_job(job: JobCreate, request: Request, db: Session = Depends(get_db)) -> JobRead:
    digest = request_key(request)
    set_transaction_limits(db)
    if digest is None:
        db_job = stage_job(db, job.payload)
    else:
        replay = replay_acceptance(db, digest, job.payload)
        if replay is not None:
            return replay
        with db.begin_nested() as candidate:
            db_job = stage_job(db, job.payload)
            won = db.scalar(
                insert(JobRequestKey).values(key_digest=digest, job_id=db_job.id,
                                            accepted_updated_at=db_job.updated_at)
                .on_conflict_do_nothing(index_elements=[JobRequestKey.key_digest])
                .returning(JobRequestKey.job_id)
            )
            if won is None:
                candidate.rollback()
        if won is None:
            # A fresh READ COMMITTED snapshot sees the winner after the unique-index wait.
            replay = replay_acceptance(db, digest, job.payload)
            if replay is None:
                raise HTTPException(status_code=503, detail="Database unavailable.")
            return replay

    if db_job.queue_transport == "sqs":
        enqueue(db, db_job.id, db_job.dispatch_generation, db_job.run_after)
    record_event(db, db_job.id, "accepted", None, "pending", 0,
                 db_job.queue_transport, db_job.dispatch_generation)
    accepted = JobRead.model_validate(db_job) if digest is None else accepted_with_key(db_job, db_job.updated_at)
    with span("db.commit"):
        db.commit()
    emit("api", "job_accepted", request_id=request.state.request_id, job_id=accepted.id)
    return accepted


@app.get("/jobs/{job_id}", response_model=JobRead)
def get_job(
    job_id: int,
    db: Session = Depends(get_db),
) -> Job:
    db_job = db.get(Job, job_id)

    if db_job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Job not found",
        )

    return db_job


@app.get("/jobs/{job_id}/history", response_model=JobHistoryPage)
def get_job_history(
    job_id: int,
    after: int = Query(default=0, ge=0, le=2**63 - 1),
    limit: int = Query(default=20, ge=1, le=100),
    db: Session = Depends(get_db),
) -> JobHistoryPage:
    set_transaction_limits(db)
    if db.scalar(select(Job.id).where(Job.id == job_id)) is None:
        raise HTTPException(status_code=404, detail="Job not found.")
    records = db.scalars(
        select(JobHistory).where(JobHistory.job_id == job_id, JobHistory.event_id > after)
        .order_by(JobHistory.event_id).limit(limit + 1)
    ).all()
    events = [JobHistoryRead.model_validate(row) for row in records[:limit]]
    return JobHistoryPage(events=events, next_after=events[-1].event_id if len(records) > limit else None)


@app.get("/jobs", response_model=list[JobRead])
def list_jobs(
    offset: int = 0,
    limit: int = 20,
    db: Session = Depends(get_db),
) -> list[Job]:
    if offset < 0 or not 1 <= limit <= 100:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="offset must be >= 0 and limit must be between 1 and 100",
        )

    statement = (
        select(Job)
        .order_by(Job.id.desc())
        .offset(offset)
        .limit(limit)
    )

    return list(db.scalars(statement).all())
