FROM python:3.12-slim

RUN groupadd -g 10001 appuser \
    && useradd -u 10001 -g 10001 -m -s /bin/sh appuser \
    && mkdir -p /app

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
RUN chown -R 10001:10001 /app

USER 10001:10001

EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
