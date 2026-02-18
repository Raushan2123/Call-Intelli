from fastapi import FastAPI
from common.logging import setup_logging
from common.config import APP_NAME
from common.kafka import make_producer

from app.routes_calls import router as calls_router
from app.routes_jobs import router as jobs_router
from app.routes_search import router as search_router

app = FastAPI(title="Call Intelligence Platform", version="0.1.0")

@app.on_event("startup")
async def on_startup():
    setup_logging(APP_NAME)
    app.state.producer = await make_producer()

@app.on_event("shutdown")
async def on_shutdown():
    p = getattr(app.state, "producer", None)
    if p:
        await p.stop()

@app.get("/health")
def health():
    return {"ok": True}

app.include_router(calls_router)
app.include_router(jobs_router)
app.include_router(search_router)
