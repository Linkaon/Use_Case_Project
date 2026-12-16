# Spark 3.5 + Delta Lake 3.2 + connecteurs Kafka / S3 (RustFS) / PostgreSQL
FROM apache/spark:3.5.3-python3

USER root
WORKDIR /opt/spark/jars
RUN set -eux; for jar in \
      io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
      io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    ; do curl -fsSLO "https://repo1.maven.org/maven2/${jar}"; done

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /opt/market
COPY jobs ./jobs
RUN mkdir -p /checkpoints /tmp/spark-ivy && chown -R 185:185 /checkpoints /tmp/spark-ivy /opt/market
USER 185
ENV PYTHONPATH=/opt/market PYTHONUNBUFFERED=1
CMD ["python3", "-m", "jobs.streaming"]
