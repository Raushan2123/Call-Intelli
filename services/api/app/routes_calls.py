import os
import time
from fastapi import APIRouter, UploadFile, File, Header, Depends, HTTPException
from sqlalchemy.orm import Session
from common.ids import new_id
from common.config import STORAGE_DIR, IDEMPOTENCY_TTL_SECONDS, JOB_TTL_SECONDS
from common.redis import get_redis
from app.db_pg import get_db
from app.schemas import UploadResponse
from aiokafka import AIOKafkaProducer
from app.deps import get_producer
from sqlalchemy import text



router = APIRouter(prefix="/v1/calls", tags=["calls"])

TOPIC_AUDIO_UPLOADED = "audio.uploaded"

@router.post("/upload", response_model=UploadResponse)
async def upload_call(
    file: UploadFile = File(...),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    db: Session = Depends(get_db),
    producer: AIOKafkaProducer = Depends(get_producer),
):
    r = get_redis()

    # idempotency: if key exists, return same job
    if idempotency_key:
        existing_job = r.get(f"idem:{idempotency_key}")
        if existing_job:
            # best-effort lookup from redis job hash
            j = r.hgetall(f"job:{existing_job}")
            call_id = j.get("call_id")
            trace_id = j.get("trace_id", "")
            return UploadResponse(
                job_id=existing_job,
                call_id=call_id or "",
                status_url=f"/v1/jobs/{existing_job}",
                trace_id=trace_id,
            )

    call_id = new_id()
    job_id = new_id()
    trace_id = new_id()

    os.makedirs(STORAGE_DIR, exist_ok=True)
    safe_name = (file.filename or "audio").replace("/", "_").replace("\\", "_")
    audio_path = os.path.join(STORAGE_DIR, f"{call_id}__{safe_name}")

    # stream-save file to disk
    size_bytes = 0
    with open(audio_path, "wb") as f:
        while True:
            chunk = await file.read(1024 * 1024)
            if not chunk:
                break
            size_bytes += len(chunk)
            f.write(chunk)

    # insert call + job (simple SQL for speed)
    db.execute(
        text("""
        INSERT INTO calls (id, audio_path, original_filename, content_type, size_bytes)
        VALUES (:id, :audio_path, :original_filename, :content_type, :size_bytes)
        """),
        {
            "id": call_id,
            "audio_path": audio_path,
            "original_filename": file.filename,
            "content_type": file.content_type,
            "size_bytes": size_bytes,
        },
    )
    db.execute(
        text("""
        INSERT INTO jobs (id, call_id, status, stage, error, trace_id)
        VALUES (:id, :call_id, :status, :stage, :error, :trace_id)
        """),
        {
            "id": job_id,
            "call_id": call_id,
            "status": "QUEUED",
            "stage": "UPLOAD_RECEIVED",
            "error": None,
            "trace_id": trace_id,
        },
    )
    db.commit()

    # cache job state in redis
    now = str(int(time.time()))
    r.hset(f"job:{job_id}", mapping={
        "job_id": job_id,
        "call_id": call_id,
        "status": "QUEUED",
        "stage": "UPLOAD_RECEIVED",
        "error": "",
        "trace_id": trace_id,
        "updated_at": now,
    })
    r.expire(f"job:{job_id}", JOB_TTL_SECONDS)

    # set idempotency mapping
    if idempotency_key:
        ok = r.set(f"idem:{idempotency_key}", job_id, nx=True, ex=IDEMPOTENCY_TTL_SECONDS)
        if not ok:
            # extremely rare race: someone set it after our check
            existing_job = r.get(f"idem:{idempotency_key}")
            if existing_job:
                return UploadResponse(
                    job_id=existing_job,
                    call_id=call_id,
                    status_url=f"/v1/jobs/{existing_job}",
                    trace_id=trace_id,
                )

        db.execute(
            text("""
            INSERT INTO idempotency_keys (key, job_id, call_id, expires_at)
            VALUES (:key, :job_id, :call_id, NOW() + (:ttl || ' seconds')::interval)
            ON CONFLICT (key) DO NOTHING
            """),
            {"key": idempotency_key, "job_id": job_id, "call_id": call_id, "ttl": IDEMPOTENCY_TTL_SECONDS},
        )
        db.commit()

    # produce kafka event
    if producer is None:
        raise HTTPException(status_code=500, detail="Kafka producer not ready")

    msg = {
        "job_id": job_id,
        "call_id": call_id,
        "trace_id": trace_id,
        "attempt": 1,
        "audio_path": audio_path,
        "original_filename": file.filename,
        "content_type": file.content_type,
        "size_bytes": size_bytes,
        "ts": int(time.time()),
    }
    await producer.send_and_wait(TOPIC_AUDIO_UPLOADED, msg)

    return UploadResponse(
        job_id=job_id,
        call_id=call_id,
        status_url=f"/v1/jobs/{job_id}",
        trace_id=trace_id,
    )
