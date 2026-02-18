import asyncio
import time
import traceback
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from pymongo import MongoClient
from redis import Redis

from common.config import KAFKA_BOOTSTRAP, REDIS_URL, MONGO_URI
from workers.analysis.nlp_models import (
    predict_sentiment, classify_call_type, extract_action_items, make_summary, quality_score
)

TOPIC_IN = "asr.done"
TOPIC_OUT = "analysis.done"
TOPIC_DLQ = "analysis.dlq"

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
        request_timeout_ms=60000,
    )

async def make_consumer() -> AIOKafkaConsumer:
    import json
    return AIOKafkaConsumer(
        TOPIC_IN,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="analysis-workers",
        enable_auto_commit=False,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        auto_offset_reset="earliest",
        request_timeout_ms=60000,
        session_timeout_ms=30000,
        heartbeat_interval_ms=3000,
        retry_backoff_ms=1000,
    )

async def handle_message(msg_value: dict, r: Redis, db, producer: AIOKafkaProducer):
    job_id = msg_value["job_id"]
    call_id = msg_value["call_id"]
    trace_id = msg_value.get("trace_id", "")
    transcript = (msg_value.get("transcript") or {}).get("full_text", "") or ""

    update_job(r, job_id, status="RUNNING", stage="ANALYSIS_RUNNING", error="")

    sent = predict_sentiment(transcript)
    ctype = classify_call_type(transcript)
    actions = extract_action_items(transcript)
    summary = make_summary(transcript)
    qscore = quality_score(sent["label"], len(transcript))

    # Store analysis in Mongo
    db.analyses.insert_one({
        "job_id": job_id,
        "call_id": call_id,
        "trace_id": trace_id,
        "sentiment": sent,
        "call_type": ctype,
        "summary": summary,
        "action_items": actions,
        "quality_score": qscore,
        "created_at": now_ts(),
    })

    out_msg = {
        "job_id": job_id,
        "call_id": call_id,
        "trace_id": trace_id,
        "attempt": msg_value.get("attempt", 1),
        "ts": now_ts(),
        "analysis": {
            "sentiment": sent,
            "call_type": ctype,
            "summary": summary,
            "action_items": actions,
            "quality_score": qscore,
        },
    }
    await producer.send_and_wait(TOPIC_OUT, out_msg)

    update_job(r, job_id, status="RUNNING", stage="ANALYSIS_DONE", error="")

async def main():
    r = redis_client()
    db = mongo_db()

    consumer = await make_consumer()
    producer = await make_producer()

    # Wait for Kafka ready (same idea as ASR)
    for i in range(60):
        try:
            await producer.start()
            await consumer.start()
            print("[ANALYSIS] Connected to Kafka.")
            break
        except Exception as e:
            print(f"[ANALYSIS] Kafka not ready (attempt {i+1}/60): {e}")
            await asyncio.sleep(2)
    else:
        raise RuntimeError("Kafka never became ready after retries")

    try:
        async for msg in consumer:
            try:
                await handle_message(msg.value, r, db, producer)
                await consumer.commit()
            except Exception as e:
                job_id = (msg.value or {}).get("job_id", "unknown")
                err = f"{type(e).__name__}: {e}"
                tb = traceback.format_exc()

                update_job(r, job_id, status="FAILED", stage="ANALYSIS_FAILED", error=err)

                dlq_msg = {
                    "original_topic": TOPIC_IN,
                    "error": err,
                    "traceback": tb[-4000:],
                    "message": msg.value,
                    "ts": now_ts(),
                }
                await producer.send_and_wait(TOPIC_DLQ, dlq_msg)
                await consumer.commit()
    finally:
        await consumer.stop()
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(main())
