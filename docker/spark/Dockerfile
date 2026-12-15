# Spark 4.3 (pip PySpark) on Python 3.12 + JDK 17, with Delta 4.5, Kafka source and S3A jars baked in.
# Same Python as local dev and CI, so jobs and unit tests run on one version.
FROM python:3.12-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java  # arm64 or amd64
ENV JAVA_HOME=/opt/java

RUN pip install --no-cache-dir pyspark==4.3.0 delta-spark==4.5.0

ARG PACKAGES=io.delta:delta-spark_4.3_2.13:4.5.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.5.0
# Resolve the packages once with Ivy, then copy only jars PySpark doesn't already ship.
RUN JARS=$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))') \
 && touch /tmp/noop.py \
 && spark-submit --conf spark.jars.ivy=/tmp/ivy --packages "$PACKAGES" /tmp/noop.py \
 && for j in /tmp/ivy/jars/*.jar; do \
      base=$(basename "$j" | sed -E 's/^[^_]+_//; s/-[0-9][0-9.]*(-[A-Za-z0-9]+)?\.jar$//'); \
      ls "$JARS" | grep -qE "^${base}-[0-9]" || cp "$j" "$JARS/"; \
    done \
 && rm -rf /tmp/ivy /tmp/noop.py

# Job libraries (own layer: keeps the big layers above cached). Pins match uv.lock.
# pyspark[connect] extras: GX imports pyspark.sql.connect, which exits if they are missing.
RUN pip install --no-cache-dir "psycopg[binary]==3.3.10" "great-expectations==1.25.0" \
    "pandas==2.3.3" "pyarrow==26.0.1" "pyspark[connect]==4.3.0"

RUN useradd --create-home --uid 1000 spark
ENV PYTHONPATH=/app/src
WORKDIR /app
COPY src /app/src
COPY jobs /app/jobs
USER spark
