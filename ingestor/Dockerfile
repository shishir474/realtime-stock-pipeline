FROM python:3.12-slim

# librdkafka (required by confluent-kafka) needs a C build toolchain at install
# time; we keep the final image lean by not caching pip artifacts.
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py .

# -u  → unbuffered stdout so logs appear immediately in `docker compose logs`
CMD ["python", "-u", "main.py"]
