import asyncio
import time
import traceback
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from pymongo import MongoClient
from redis import Redis

from common.config import KAFKA_BOOTSTRAP, REDIS_URL, MONGO_URI, STORAGE_DIR
from workers.asr.whisper_asr import transcribe

TOPIC_IN = "audio.uploaded"
TOPIC_OUT = "asr.done"
TOPIC_DLQ = "audio.dlq"

def redis_client() -> Redis:
    return Redis.from_url(REDIS_URL, decode_responses=True)

def mongo_db():
    return MongoClient(MONGO_URI)["callintel"]

def now_ts() -> int:
    return int(time.time())

def update_job(r: Redis, job_id: str, **fields):
    fields["updated_at"] = str(now_ts())
    r.hset(f"job:{job_id}", mapping={k: ("" if v is None else str(v)) for k, v in fields.items()})

async def make_producer() -> AIOKafkaProducer:
    import json
    return AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

async def make_consumer() -> AIOKafkaConsumer:
    import json
    return AIOKafkaConsumer(
        TOPIC_IN,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="asr-workers",
        enable_auto_commit=False,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        auto_offset_reset="earliest",
    )

async def handle_message(msg_value: dict, r: Redis, db, producer: AIOKafkaProducer):
    job_id = msg_value["job_id"]
    call_id = msg_value["call_id"]
    trace_id = msg_value.get("trace_id", "")
    audio_path = msg_value["audio_path"]

    # Basic safety: ensure audio path exists
    if not audio_path:
        raise RuntimeError("audio_path missing in message")
    # If audio path is relative, resolve against STORAGE_DIR
    if not audio_path.startswith("/") and STORAGE_DIR:
        audio_path = f"{STORAGE_DIR.rstrip('/')}/{audio_path.lstrip('/')}"

    update_job(r, job_id, status="RUNNING", stage="ASR_RUNNING", error="")

    asr_result = transcribe(audio_path)
    segments = asr_result.get("segments", [])
    full_text = asr_result.get("full_text", "")

    # Store in Mongo
    db.transcripts.insert_one({
        "job_id": job_id,
        "call_id": call_id,
        "trace_id": trace_id,
        "segments": segments,
        "full_text": full_text,
        "provider": __import__("os").getenv("ASR_PROVIDER", "stub"),
        "created_at": now_ts(),
    })

    # Emit next stage
    out_msg = {
        "job_id": job_id,
        "call_id": call_id,
        "trace_id": trace_id,
        "attempt": msg_value.get("attempt", 1),
        "ts": now_ts(),
        "transcript": {
            "full_text": full_text,
            "num_segments": len(segments),
        },
    }
    await producer.send_and_wait(TOPIC_OUT, out_msg)

    update_job(r, job_id, status="RUNNING", stage="ASR_DONE", error="")

async def main():
    r = redis_client()
    db = mongo_db()

    consumer = await make_consumer()
    producer = await make_producer()

    # Wait for Kafka to become ready
    for i in range(60):
        try:
            await producer.start()
            await consumer.start()
            print("[ASR] Connected to Kafka.")
            break
        except Exception as e:
            print(f"[ASR] Kafka not ready (attempt {i+1}/60): {e}")
            await asyncio.sleep(2)
    else:
        raise RuntimeError("Kafka never became ready after retries")

    try:
        async for msg in consumer:
            try:
                await handle_message(msg.value, r, db, producer)
                await consumer.commit()
            except Exception as e:
                # DLQ + mark failed
                job_id = msg.value.get("job_id", "unknown")
                err = f"{type(e).__name__}: {e}"
                tb = traceback.format_exc()

                update_job(r, job_id, status="FAILED", stage="ASR_FAILED", error=err)

                dlq_msg = {
                    "original_topic": TOPIC_IN,
                    "error": err,
                    "traceback": tb[-4000:],  # keep it bounded
                    "message": msg.value,
                    "ts": now_ts(),
                }
                await producer.send_and_wait(TOPIC_DLQ, dlq_msg)

                # commit offset so it doesn't loop forever
                await consumer.commit()
    finally:
        await consumer.stop()
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(main())
