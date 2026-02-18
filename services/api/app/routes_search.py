import os
from fastapi import APIRouter, Query

from common.faiss_store import FaissStore

router = APIRouter(prefix="/v1/search", tags=["search"])

FAISS_DIR = os.getenv("FAISS_DIR", "/faiss")
store = FaissStore(FAISS_DIR)

@router.get("")
def search(q: str = Query(..., min_length=1), k: int = 5):
    results = store.search(q, k=k)
    return {"query": q, "k": k, "results": results}
