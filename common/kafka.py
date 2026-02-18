import json
from aiokafka import AIOKafkaProducer
from common.config import KAFKA_BOOTSTRAP

def json_dumps(v: dict) -> bytes:
    return json.dumps(v, ensure_ascii=False).encode("utf-8")

async def make_producer() -> AIOKafkaProducer:
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=json_dumps,
    )
    await producer.start()
    return producer
