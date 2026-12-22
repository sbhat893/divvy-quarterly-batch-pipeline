FROM python:3.12-slim

RUN groupadd -g 10001 appuser \
    && useradd -u 10001 -g 10001 -m -s /bin/sh appuser \
    && mkdir -p /app /data/raw /data/curated \
    && chown -R 10001:10001 /app /data

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY --chown=10001:10001 ingest.py .

USER 10001:10001

CMD ["python", "-u", "ingest.py"]
