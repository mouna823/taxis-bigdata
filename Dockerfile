# Une seule image pour tout notre code Python : Airflow + Spark + MLflow + Streamlit.
FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:3.4.1-python3.11
USER root
COPY --from=java /opt/java/openjdk /opt/java
ENV JAVA_HOME=/opt/java PATH=/opt/java/bin:$PATH

# Nos bibliothèques vont dans un environnement séparé (/opt/spark-env)
# pour ne pas entrer en conflit avec celles d'Airflow.
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/spark-env \
 && /opt/spark-env/bin/pip install --no-cache-dir -r /tmp/requirements.txt

# Connecteurs Java de Spark : Delta Lake, Kafka et PostgreSQL.
RUN cd /opt/spark-env/lib/python3.11/site-packages/pyspark/jars \
 && for jar in \
    io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar \
    io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar \
    org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.7/spark-sql-kafka-0-10_2.12-3.5.7.jar \
    org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.7/spark-token-provider-kafka-0-10_2.12-3.5.7.jar \
    org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
    org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar ; \
    do curl -fsSLO --retry 10 --retry-all-errors https://repo1.maven.org/maven2/$jar || exit 1 ; done

# Le dossier /data (le lakehouse) appartient à l'utilisateur airflow, pas à root.
RUN mkdir -p /data && chown airflow:root /data
USER airflow
ENV PYTHONPATH=/app/etapes PYTHONUNBUFFERED=1
WORKDIR /app
