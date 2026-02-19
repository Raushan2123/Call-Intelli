import asyncio
import os
import time
import traceback
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from pymongo import MongoClient
from redis import Redis

from common.config import KAFKA_BOOTSTRAP, REDIS_URL, MONGO_URI

TOPIC_IN = "audio.uploaded"
TOPIC_OUT = "asr.done"
TOPIC_DLQ = "audio.dlq"

ASR_PROVIDER = os.getenv("ASR_PROVIDER", "stub")  # stub | whisper
WHISPER_MODEL = os.getenv("WHISPER_MODEL", "small.en")
WHISPER_DEVICE = os.getenv("WHISPER_DEVICE", "cpu")
WHISPER_COMPUTE_TYPE = os.getenv("WHISPER_COMPUTE_TYPE", "int8")

_whisper_model = None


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
        group_id="asr-workers",
        enable_auto_commit=False,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        auto_offset_reset="earliest",
        request_timeout_ms=60000,
        session_timeout_ms=30000,
        heartbeat_interval_ms=3000,
        retry_backoff_ms=1000,
    )


def run_asr(audio_path: str):
    global _whisper_model

    if ASR_PROVIDER == "stub":
        full_text = "Hello, thanks for calling support. I want a refund, I'm really upset about this."
        segments = [
            {"start": 0.0, "end": 2.0, "text": "Hello, thanks for calling support."},
            {"start": 2.0, "end": 6.0, "text": "I want a refund, I'm really upset about this."},
        ]
        return full_text, segments, {"provider": "stub", "model": "stub"}

    from faster_whisper import WhisperModel
    if _whisper_model is None:
        _whisper_model = WhisperModel(
            WHISPER_MODEL,
            device=WHISPER_DEVICE,
            compute_type=WHISPER_COMPUTE_TYPE,
        )

    seg_iter, info = _whisper_model.transcribe(audio_path, vad_filter=True)
    segments = []
    texts = []
    for s in seg_iter:
        t = (s.text or "").strip()
        if t:
            texts.append(t)
            segments.append({"start": float(s.start), "end": float(s.end), "text": t})
    full_text = " ".join(texts).strip()
    return full_text, segments, {"provider": "whisper", "model": WHISPER_MODEL, "lang": getattr(info, "language", None)}


async def main():
    r = redis_client()
    db = mongo_db()

    consumer = await make_consumer()
    producer = await make_producer()

    # wait for Kafka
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
            v = msg.value
            job_id = v["job_id"]
            call_id = v["call_id"]
            trace_id = v.get("trace_id", "")
            audio_path = v.get("audio_path") or v.get("path")  # support either key

            try:
                update_job(r, job_id, status="RUNNING", stage="ASR_RUNNING", error="")

                if not audio_path:
                    raise RuntimeError("audio_path missing in message")

                full_text, segments, meta = run_asr(audio_path)

                db.transcripts.insert_one({
                    "job_id": job_id,
                    "call_id": call_id,
                    "trace_id": trace_id,
                    "audio_path": audio_path,
                    "provider": meta.get("provider"),
                    "model": meta.get("model"),
                    "segments": segments,
                    "full_text": full_text,
                    "created_at": now_ts(),
                })

                out_msg = {
                    "job_id": job_id,
                    "call_id": call_id,
                    "trace_id": trace_id,
                    "attempt": v.get("attempt", 1),
                    "ts": now_ts(),
                    "transcript": {
                        "full_text": full_text,
                        "num_segments": len(segments),
                    }
                }
                await producer.send_and_wait(TOPIC_OUT, out_msg)

                update_job(r, job_id, status="RUNNING", stage="ASR_DONE", error="")
                await consumer.commit()

            except Exception as e:
                err = f"{type(e).__name__}: {e}"
                tb = traceback.format_exc()

                update_job(r, job_id, status="FAILED", stage="ASR_FAILED", error=err)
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
