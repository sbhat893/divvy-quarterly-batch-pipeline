FROM apache/spark:3.5.10-python3

USER root

RUN curl -fsSL https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
        -o /opt/spark/jars/postgresql-42.7.4.jar \
    && groupadd -g 10001 appuser \
    && useradd -u 10001 -g 10001 -d /home/appuser -m -s /bin/bash appuser \
    && mkdir -p /app /data/raw /data/curated \
    && chown -R 10001:10001 /home/appuser /app /data

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY --chown=10001:10001 preprocess.py aggregate.py run_processing.sh ./
RUN chmod +x /app/run_processing.sh

ENV HOME=/home/appuser
USER 10001:10001

CMD ["/app/run_processing.sh"]
