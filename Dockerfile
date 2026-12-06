FROM python:3.15-slim
WORKDIR /app
COPY pyproject.toml ./
COPY spark_kafka_lag/ ./spark_kafka_lag/
RUN pip install --no-cache-dir .
USER 65532:65532
EXPOSE 9469
ENTRYPOINT ["spark-kafka-lag", "--config", "/config/config.yml"]
