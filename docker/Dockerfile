FROM python:3.11-slim-bookworm


RUN apt-get update && apt-get install -y \
    openjdk-17-jre-headless \
    procps \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*



RUN pip install --no-cache-dir \
    pyspark==3.5.3 \
    delta-spark==3.2.1 \
    jupyterlab


ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}" 

# Connectors: Kafka, MinIO (S3A), Delta. Versions must match Spark 3.5.3 / Scala 2.12 / Hadoop 3.3.4
RUN cd "${SPARK_HOME}/jars" && \
    M=https://repo1.maven.org/maven2 && \
    for jar in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
      io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar ; \
    do curl -fsSLO --retry 3 "$M/$jar" || exit 1; done

# Used by producer.py
RUN pip install --no-cache-dir kafka-python==3.0.13

# Partie 6: GraphFrames (JAR + Python package, same version) and the graph drawing
RUN curl -fsSL --retry 3 -o "${SPARK_HOME}/jars/graphframes-spark3_2.12-0.9.3.jar" \
      https://repo1.maven.org/maven2/io/graphframes/graphframes-spark3_2.12/0.9.3/graphframes-spark3_2.12-0.9.3.jar && \
    pip install --no-cache-dir graphframes-py==0.9.3 networkx==3.4.2 matplotlib==3.9.4

WORKDIR /workspace
