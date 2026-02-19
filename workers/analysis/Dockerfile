FROM python:3.11-slim

WORKDIR /app

# libgomp1 is commonly needed by torch/FAISS/OpenMP deps on slim images
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
  && rm -rf /var/lib/apt/lists/*

COPY workers/analysis/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY common /app/common
COPY workers/analysis /app/workers/analysis

ENV PYTHONPATH=/app

CMD ["python", "-m", "workers.analysis.main"]
