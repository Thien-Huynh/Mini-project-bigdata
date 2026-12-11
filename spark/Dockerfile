FROM bitnamilegacy/spark:3.4.2

USER root

# Spark 3.4.2 / Scala 2.12 — download jars vào thư mục jars của Spark
ARG SPARK_VERSION=3.4.2
ARG SCALA_VERSION=2.12
ARG PG_JDBC_VERSION=42.6.0
ARG MVN=https://repo1.maven.org/maven2

ENV SPARK_JARS_DIR=/opt/bitnami/spark/jars

# Image bitnami không có curl → tải jar bằng Python (spark-sql-kafka, kafka-clients, JDBC...)
COPY fetch_jars.py /tmp/fetch_jars.py
RUN python3 /tmp/fetch_jars.py && rm /tmp/fetch_jars.py

# Python dependencies cho các job
RUN pip install --no-cache-dir psycopg2-binary pandas

USER 1001
