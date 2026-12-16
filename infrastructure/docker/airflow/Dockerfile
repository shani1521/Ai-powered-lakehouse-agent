
FROM apache/airflow:3.0.2-python3.12

USER root

ARG SPARK_VERSION=3.5.6
ARG ICEBERG_VERSION=1.10.0

ENV SPARK_HOME=/opt/spark
ENV HADOOP_CONF_DIR=/opt/hadoop-conf
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
ENV PYSPARK_PYTHON=python
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PATH="${SPARK_HOME}/bin:${PATH}"

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    curl \
    ca-certificates && \
    rm -rf /var/lib/apt/lists/*

RUN curl -fL \
    "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
    -o /tmp/spark.tgz && \
    tar -xzf /tmp/spark.tgz -C /opt && \
    mv "/opt/spark-${SPARK_VERSION}-bin-hadoop3" "${SPARK_HOME}" && \
    rm /tmp/spark.tgz

RUN curl -fL \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
    -o "${SPARK_HOME}/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow-providers-apache-spark==5.3.0" \
    --constraint \
    "https://raw.githubusercontent.com/apache/airflow/constraints-3.0.2/constraints-3.12.txt"

WORKDIR /opt/airflow
