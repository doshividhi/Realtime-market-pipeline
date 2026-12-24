FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.16.2 websockets==17.4 pandas==3.1.2 numpy==2.5.5
COPY producer ./producer
COPY scripts ./scripts
COPY docker/producer-entrypoint.sh /entrypoint.sh
ENTRYPOINT ["sh", "/entrypoint.sh"]
