from redis import Redis
from common.config import REDIS_URL

def get_redis() -> Redis:
    # decode_responses=True -> returns str not bytes
    return Redis.from_url(REDIS_URL, decode_responses=True)
