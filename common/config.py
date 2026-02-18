import os

def getenv(name: str, default: str | None = None) -> str:
    v = os.getenv(name, default)
    if v is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return v

KAFKA_BOOTSTRAP = getenv("KAFKA_BOOTSTRAP", "kafka:9092")
REDIS_URL = getenv("REDIS_URL", "redis://redis:6379/0")
POSTGRES_DSN = getenv("POSTGRES_DSN", "postgresql+psycopg2://app:app@postgres:5432/callintel")
MONGO_URI = getenv("MONGO_URI", "mongodb://mongo:27017")
STORAGE_DIR = getenv("STORAGE_DIR", "/data")

APP_NAME = getenv("APP_NAME", "call-intel-api")
IDEMPOTENCY_TTL_SECONDS = int(getenv("IDEMPOTENCY_TTL_SECONDS", "604800"))  # 7 days
JOB_TTL_SECONDS = int(getenv("JOB_TTL_SECONDS", "86400"))  # 1 day
