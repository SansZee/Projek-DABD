# Spark + Delta + Kafka + Avro + S3A, semua jar di-bake agar reproducible.
FROM apache/spark:3.5.1-python3

ARG MAVEN=https://repo1.maven.org/maven2

USER root
RUN set -eux; \
    cd /opt/spark/jars; \
    for path in \
      io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar \
      io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
      org/apache/spark/spark-avro_2.12/3.5.1/spark-avro_2.12-3.5.1.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
    ; do \
      curl -fsSLO "$MAVEN/$path"; \
    done; \
    ls -lh delta-spark_2.12-3.2.0.jar spark-sql-kafka-0-10_2.12-3.5.1.jar hadoop-aws-3.3.4.jar

RUN pip install --no-cache-dir --no-deps delta-spark==3.2.0 \
    && pip install --no-cache-dir 'psycopg[binary]>=3.2,<4'

USER spark
WORKDIR /opt/app
