FROM apache/spark:3.5.8-scala2.12-java17-python3-ubuntu

USER root
COPY requirements.txt /tmp/requirements-kafka.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-kafka.txt \
    && install -d -o spark -g "$(id -gn spark)" /checkpoints \
    && touch /checkpoints/.volumen \
    && chown spark /checkpoints/.volumen

COPY docker/ivysettings.xml /tmp/ivysettings-kafka.xml
RUN printf '%s\n' 'print("Conector Kafka resuelto")' > /tmp/preparar-conector.py \
    && /opt/spark/bin/spark-submit --master 'local[1]' \
       --conf spark.jars.ivy=/tmp/ivy-kafka \
       --conf spark.jars.ivySettings=/tmp/ivysettings-kafka.xml \
       --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 \
       /tmp/preparar-conector.py \
    && cp /tmp/ivy-kafka/jars/org.apache.commons_commons-pool2-*.jar \
          /tmp/ivy-kafka/jars/org.apache.kafka_kafka-clients-*.jar \
          /tmp/ivy-kafka/jars/org.apache.spark_spark-*-kafka-0-10_*.jar /opt/spark/jars/ \
    && rm -rf /tmp/ivy-kafka /tmp/preparar-conector.py /tmp/ivysettings-kafka.xml

USER spark
ENV PYTHONDONTWRITEBYTECODE=1
