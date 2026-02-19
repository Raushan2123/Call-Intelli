import os
import numpy as np

EMBED_PROVIDER = os.getenv("EMBED_PROVIDER", "hash")  # hash | sbert
SBERT_MODEL = os.getenv("SBERT_MODEL", "sentence-transformers/all-MiniLM-L6-v2")
HASH_DIM = int(os.getenv("EMBED_DIM", "384"))

_sbert_model = None


def embed_text(text: str) -> np.ndarray:
    text = (text or "").strip()

    if EMBED_PROVIDER == "sbert":
        global _sbert_model
        if _sbert_model is None:
            from sentence_transformers import SentenceTransformer
            _sbert_model = SentenceTransformer(SBERT_MODEL)
        v = _sbert_model.encode([text], normalize_embeddings=True)[0]
        return np.array(v, dtype="float32")

    # fallback: deterministic hashing embedding
    import re, hashlib
    token_re = re.compile(r"[a-z0-9']+")
    v = np.zeros(HASH_DIM, dtype="float32")
    for tok in token_re.findall(text.lower()):
        h = hashlib.md5(tok.encode("utf-8")).digest()
        idx = int.from_bytes(h[:4], "little") % HASH_DIM
        v[idx] += 1.0
    n = float(np.linalg.norm(v))
    if n > 0:
        v /= n
    return v
