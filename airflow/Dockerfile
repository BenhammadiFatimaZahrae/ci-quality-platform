# Airflow + Java 17 + Spark 3.5.3 (meme version que le cluster) + jars S3A/Hudi/Postgres
FROM apache/airflow:2.10.5-python3.10

USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java

# Distribution Spark identique a celle des conteneurs spark-master / spark-worker
COPY --from=apache/spark:3.5.3 /opt/spark /opt/spark

ARG MVN=https://repo1.maven.org/maven2
WORKDIR /opt/spark/jars
RUN printf '#!/bin/sh\nfor i in $(seq 1 30); do\n  curl -fsSL -C - -O "$1" && exit 0\n  echo "retry $i pour $1"; sleep 3\ndone\nexit 1\n' > /usr/local/bin/dl && chmod +x /usr/local/bin/dl
RUN dl $MVN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
RUN dl $MVN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
RUN dl $MVN/org/apache/hudi/hudi-spark3.5-bundle_2.12/0.15.0/hudi-spark3.5-bundle_2.12-0.15.0.jar
RUN dl $MVN/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
WORKDIR /opt/airflow

ENV JAVA_HOME=/opt/java \
    SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:${PATH}"

USER airflow
# numpy est necessaire pour MLlib (train_model.py)
RUN pip install --no-cache-dir numpy
