import time
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from common.redis import get_redis
from app.db_pg import get_db
from app.schemas import JobStatusResponse
from sqlalchemy import text


router = APIRouter(prefix="/v1/jobs", tags=["jobs"])

@router.get("/{job_id}", response_model=JobStatusResponse)
def get_job(job_id: str, db: Session = Depends(get_db)):
    r = get_redis()

    cached = r.hgetall(f"job:{job_id}")
    if cached:
        return JobStatusResponse(
            job_id=job_id,
            call_id=cached.get("call_id"),
            status=cached.get("status", "UNKNOWN"),
            stage=cached.get("stage", "UNKNOWN"),
            error=cached.get("error") or None,
            trace_id=cached.get("trace_id") or None,
            updated_at=cached.get("updated_at") or None,
        )

    row = db.execute(
        text("SELECT id, call_id, status, stage, error, trace_id, updated_at FROM jobs WHERE id = :id"),
        {"id": job_id},
    ).fetchone()

    if not row:
        raise HTTPException(status_code=404, detail="Job not found")

    # best-effort cache it
    r.hset(f"job:{job_id}", mapping={
        "job_id": str(row.id),
        "call_id": str(row.call_id),
        "status": row.status,
        "stage": row.stage,
        "error": row.error or "",
        "trace_id": str(row.trace_id),
        "updated_at": str(int(time.time())),
    })

    return JobStatusResponse(
        job_id=str(row.id),
        call_id=str(row.call_id),
        status=row.status,
        stage=row.stage,
        error=row.error,
        trace_id=str(row.trace_id),
        updated_at=str(row.updated_at),
    )
