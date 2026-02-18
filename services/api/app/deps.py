from aiokafka import AIOKafkaProducer
from fastapi import Request

def get_producer(request: Request) -> AIOKafkaProducer:
    return request.app.state.producer
