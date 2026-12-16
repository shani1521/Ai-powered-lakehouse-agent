
FROM eclipse-temurin:17-jre-jammy

ARG SPARK_VERSION=3.5.6
ARG ICEBERG_VERSION=1.10.0

ENV SPARK_HOME=/opt/spark
ENV HADOOP_CONF_DIR=/opt/hadoop-conf
ENV PYSPARK_PYTHON=/usr/bin/python3
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PATH="${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    bash \
    ca-certificates \
    curl \
    procps \
    python3 \
    python3-pip && \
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

WORKDIR /opt/spark

CMD ["spark-submit", "--version"]
