FROM apache/spark:3.5.3

USER root
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

ARG MVN=https://repo1.maven.org/maven2
WORKDIR /opt/spark/jars

# Reprend le telechargement (-C -) jusqu'a 30 fois si la connexion coupe
RUN printf '#!/bin/sh\nfor i in $(seq 1 30); do\n  curl -fsSL -C - -O "$1" && exit 0\n  echo "retry $i pour $1"; sleep 3\ndone\nexit 1\n' > /usr/local/bin/dl && chmod +x /usr/local/bin/dl

RUN dl $MVN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
RUN dl $MVN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
RUN dl $MVN/org/apache/hudi/hudi-spark3.5-bundle_2.12/0.15.0/hudi-spark3.5-bundle_2.12-0.15.0.jar
RUN dl $MVN/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar
RUN dl $MVN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar
RUN dl $MVN/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar
RUN dl $MVN/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
RUN dl $MVN/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
WORKDIR /opt/spark

RUN mkdir -p /opt/spark/jobs /tmp/spark-events && chown -R spark:spark /opt/spark/jobs /tmp/spark-events
# numpy est necessaire pour MLlib
RUN apt-get update && apt-get install -y --no-install-recommends python3-numpy \
    && rm -rf /var/lib/apt/lists/*

USER spark
