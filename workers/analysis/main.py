import asyncio
import os
import time
import traceback
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from pymongo import MongoClient
from redis import Redis

from common.config import KAFKA_BOOTSTRAP, REDIS_URL, MONGO_URI

TOPIC_IN = "asr.done"
TOPIC_OUT = "analysis.done"
TOPIC_DLQ = "analysis.dlq"

SENTIMENT_MODEL = os.getenv(
    "SENTIMENT_MODEL",
    "distilbert-base-uncased-finetuned-sst-2-english"
)

_sentiment_pipe = None


def redis_client() -> Redis:
    return Redis.from_url(REDIS_URL, decode_responses=True)


def mongo_db():
    return MongoClient(MONGO_URI)["callintel"]


def now_ts() -> int:
    return int(time.time())


def update_job(r: Redis, job_id: str, **fields):
    fields["updated_at"] = str(now_ts())
    r.hset(
        f"job:{job_id}",
        mapping={k: ("" if v is None else str(v)) for k, v in fields.items()},
    )


def get_sentiment(text: str) -> dict:
    """
    Returns: {"label": "negative"|"positive", "score": float}
    """
    global _sentiment_pipe
    if _sentiment_pipe is None:
        from transformers import pipeline
        # device=-1 => CPU
        _sentiment_pipe = pipeline(
            "sentiment-analysis",
            model=SENTIMENT_MODEL,
            device=-1,
        )

    out = _sentiment_pipe((text or "").strip())
    # out is like [{"label":"NEGATIVE","score":0.99}]
    label = (out[0].get("label") or "").lower()
    score = float(out[0].get("score") or 0.0)

    # normalize labels to "negative"/"positive"
    if "neg" in label:
        label = "negative"
    elif "pos" in label:
        label = "positive"
    else:
        label = label or "unknown"

    return {"label": label, "score": score}


def classify_call_type(text: str) -> str:
    t = (text or "").lower()
    if "refund" in t or "money back" in t:
        return "refund_request"
    if "cancel" in t:
        return "cancellation"
    if "delivery" in t or "late" in t:
        return "delivery_issue"
    return "general_support"


def summarize(text: str) -> str:
    # keep it simple for now (LLM later). Just trim.
    t = " ".join((text or "").split())
    if len(t) <= 140:
        return t
    return t[:140].rstrip() + "..."


def action_items(text: str):
    t = (text or "").lower()
    items = []
    if "refund" in t:
        items.append("Initiate refund verification and processing.")
    if "complaint" in t or "unhappy" in t or "upset" in t or "angry" in t:
        items.append("Escalate to support lead and follow up with customer.")
    if not items:
        items.append("Follow up with customer and resolve the reported issue.")
    return items[:3]


def quality_score(text: str) -> int:
    # simple proxy: longer transcript => better confidence for downstream
    n = len((text or "").split())
    if n >= 25:
        return 85
    if n >= 12:
        return 70
    if n >= 6:
        return 55
    return 40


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


async def main():
    r = redis_client()
    db = mongo_db()

    consumer = await make_consumer()
    producer = await make_producer()

    # wait for kafka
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
            v = msg.value
            job_id = v["job_id"]
            call_id = v["call_id"]
            trace_id = v.get("trace_id", "")

            try:
                update_job(r, job_id, status="RUNNING", stage="ANALYSIS_RUNNING", error="")

                # Prefer msg transcript; fallback to Mongo
                text = (((v.get("transcript") or {}).get("full_text")) or "").strip()
                if not text:
                    tr = db.transcripts.find_one({"job_id": job_id}, sort=[("created_at", -1)]) or {}
                    text = (tr.get("full_text") or "").strip()

                if not text:
                    raise RuntimeError("No transcript text available for analysis.")

                sent = get_sentiment(text)
                ctype = classify_call_type(text)
                summ = summarize(text)
                acts = action_items(text)
                q = quality_score(text)

                db.analyses.insert_one({
                    "job_id": job_id,
                    "call_id": call_id,
                    "trace_id": trace_id,
                    "sentiment": sent,         # {"label": "...", "score": ...}
                    "call_type": ctype,
                    "summary": summ,
                    "action_items": acts,
                    "quality_score": q,
                    "created_at": now_ts(),
                })

                out_msg = {
                    "job_id": job_id,
                    "call_id": call_id,
                    "trace_id": trace_id,
                    "attempt": v.get("attempt", 1),
                    "ts": now_ts(),
                    "analysis": {
                        "sentiment": sent,
                        "call_type": ctype,
                        "summary": summ,
                        "action_items": acts,
                        "quality_score": q,
                    }
                }

                await producer.send_and_wait(TOPIC_OUT, out_msg)
                update_job(r, job_id, status="RUNNING", stage="ANALYSIS_DONE", error="")
                await consumer.commit()

            except Exception as e:
                err = f"{type(e).__name__}: {e}"
                tb = traceback.format_exc()
                update_job(r, job_id, status="FAILED", stage="ANALYSIS_FAILED", error=err)

                dlq_msg = {
                    "original_topic": TOPIC_IN,
                    "error": err,
                    "traceback": tb[-4000:],
                    "message": v,
                    "ts": now_ts(),
                }
                await producer.send_and_wait(TOPIC_DLQ, dlq_msg)
                await consumer.commit()

    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
