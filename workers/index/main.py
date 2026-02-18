import asyncio
import time
import traceback
from aiokafka import AIOKafkaConsumer
from pymongo import MongoClient
from redis import Redis

from common.config import KAFKA_BOOTSTRAP, REDIS_URL, MONGO_URI
from common.faiss_store import FaissStore

TOPIC_IN = "analysis.done"
TOPIC_DLQ = "index.dlq"

FAISS_DIR = __import__("os").getenv("FAISS_DIR", "/faiss")

def redis_client() -> Redis:
    return Redis.from_url(REDIS_URL, decode_responses=True)

def mongo_db():
    return MongoClient(MONGO_URI)["callintel"]

def now_ts() -> int:
    return int(time.time())

def update_job(r: Redis, job_id: str, **fields):
    fields["updated_at"] = str(now_ts())
    r.hset(f"job:{job_id}", mapping={k: ("" if v is None else str(v)) for k, v in fields.items()})

async def make_consumer() -> AIOKafkaConsumer:
    import json
    return AIOKafkaConsumer(
        TOPIC_IN,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="index-workers",
        enable_auto_commit=False,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        auto_offset_reset="earliest",
        request_timeout_ms=60000,
        session_timeout_ms=30000,
        heartbeat_interval_ms=3000,
        retry_backoff_ms=1000,
    )

async def main():
    r = redis_client()
    db = mongo_db()
    store = FaissStore(FAISS_DIR)

    consumer = await make_consumer()

    # wait for Kafka
    for i in range(60):
        try:
            await consumer.start()
            print("[INDEX] Connected to Kafka.")
            break
        except Exception as e:
            print(f"[INDEX] Kafka not ready (attempt {i+1}/60): {e}")
            await asyncio.sleep(2)
    else:
        raise RuntimeError("Kafka never became ready after retries")

    try:
        async for msg in consumer:
            try:
                v = msg.value
                job_id = v["job_id"]
                call_id = v["call_id"]
                trace_id = v.get("trace_id", "")

                update_job(r, job_id, status="RUNNING", stage="INDEXING_RUNNING", error="")

                # Pull transcript + analysis from Mongo (most recent)
                tr = db.transcripts.find_one({"job_id": job_id}, sort=[("created_at", -1)]) or {}
                an = db.analyses.find_one({"job_id": job_id}, sort=[("created_at", -1)]) or {}

                text = (tr.get("full_text") or an.get("summary") or "").strip()
                if not text:
                    raise RuntimeError("No text found to index (missing transcript/summary).")

                meta = {
                    "job_id": job_id,
                    "call_id": call_id,
                    "trace_id": trace_id,
                    "summary": an.get("summary", ""),
                    "sentiment": (an.get("sentiment") or {}).get("label", ""),
                    "call_type": an.get("call_type", ""),
                    "ts": now_ts(),
                }

                vid = store.add(text=text, meta=meta)

                update_job(r, job_id, status="RUNNING", stage="INDEX_DONE", error="")
                await consumer.commit()
                print(f"[INDEX] Indexed job={job_id} vid={vid}")

            except Exception as e:
                job_id = (msg.value or {}).get("job_id", "unknown")
                err = f"{type(e).__name__}: {e}"
                tb = traceback.format_exc()

                update_job(r, job_id, status="FAILED", stage="INDEX_FAILED", error=err)
                # We won’t publish a DLQ event right now (keep it simple).
                print(f"[INDEX][DLQ] job={job_id} err={err}\n{tb[-2000:]}")
                await consumer.commit()

    finally:
        await consumer.stop()

if __name__ == "__main__":
    asyncio.run(main())
