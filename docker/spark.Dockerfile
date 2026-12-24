FROM python:3.12-slim
# Spark needs Java.
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
RUN pip install --no-cache-dir pyspark==4.3.0 "psycopg[binary]==3.3.11" pandas==3.1.2 numpy==2.5.5 pyarrow==27.0.0
COPY streaming ./streaming
COPY db ./db
# Download the Kafka connector once at build time so startup is fast.
RUN python -c "from pyspark.sql import SparkSession; import pyspark; \
SparkSession.builder.config('spark.jars.packages', f'org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}').getOrCreate().stop()"
CMD ["python", "-m", "streaming.job", "--source", "kafka"]
