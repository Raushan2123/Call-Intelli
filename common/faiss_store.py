import json
from pathlib import Path
from typing import Dict, Any, List

import numpy as np
import faiss

from common.embeddings import embed_text


class FaissStore:
    def __init__(self, faiss_dir: str):
        self.dir = Path(faiss_dir)
        self.dir.mkdir(parents=True, exist_ok=True)

        self.index_path = self.dir / "calls.index"
        self.meta_path = self.dir / "meta.jsonl"

        self._index = None
        self._meta: Dict[int, Dict[str, Any]] = {}
        self._loaded_mtime = -1.0

    def _new_index(self):
        dim = int(embed_text("dim probe").shape[0])
        base = faiss.IndexFlatIP(dim)  # cosine if vectors are normalized
        return faiss.IndexIDMap2(base)

    def _load_meta(self):
        self._meta = {}
        if not self.meta_path.exists():
            return
        with self.meta_path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                self._meta[int(obj["vid"])] = obj

    def load_if_changed(self):
        mtime = self.index_path.stat().st_mtime if self.index_path.exists() else -1.0
        if self._index is not None and mtime == self._loaded_mtime:
            return

        if self.index_path.exists():
            self._index = faiss.read_index(str(self.index_path))
        else:
            self._index = self._new_index()

        self._load_meta()
        self._loaded_mtime = mtime

    def _next_vid(self) -> int:
        return (max(self._meta.keys()) + 1) if self._meta else 1

    def add(self, text: str, meta: Dict[str, Any]) -> int:
        self.load_if_changed()

        vid = self._next_vid()
        vec = embed_text(text).astype("float32")
        self._index.add_with_ids(vec.reshape(1, -1), np.array([vid], dtype="int64"))

        record = {"vid": vid, **meta}
        with self.meta_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")

        faiss.write_index(self._index, str(self.index_path))
        self._meta[vid] = record
        self._loaded_mtime = self.index_path.stat().st_mtime
        return vid

    def search(self, query: str, k: int = 5) -> List[Dict[str, Any]]:
        self.load_if_changed()
        if self._index.ntotal == 0:
            return []

        qv = embed_text(query).astype("float32").reshape(1, -1)
        D, I = self._index.search(qv, k)

        out = []
        for score, vid in zip(D[0].tolist(), I[0].tolist()):
            if vid == -1:
                continue
            meta = self._meta.get(int(vid), {})
            out.append({"score": float(score), **meta})
        return out
