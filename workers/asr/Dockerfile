FROM python:3.11-slim

WORKDIR /app

# ffmpeg for mp3/wav decoding
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg libgomp1 \
  && rm -rf /var/lib/apt/lists/*

COPY workers/asr/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY common /app/common
COPY workers/asr /app/workers/asr

ENV PYTHONPATH=/app

CMD ["python", "-m", "workers.asr.main"]
