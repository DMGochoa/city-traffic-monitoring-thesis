# Imagen de Spark del prototipo: misma base que el clúster del Objetivo 3
# (spark:3.5.8) + conectores de Kafka, Delta Lake y JDBC de PostgreSQL
# descargados en tiempo de construcción (sin --packages en tiempo de ejecución).
FROM spark:3.5.8-scala2.12-java17-python3-ubuntu

USER root

RUN pip install --no-cache-dir pyspark==3.5.8 delta-spark==3.2.1 psycopg2-binary==2.9.10 \
        pyyaml pandas numpy

RUN python3 - <<'EOF'
import urllib.request, pathlib
base = "https://repo1.maven.org/maven2/"
jars = [
    "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.8/spark-sql-kafka-0-10_2.12-3.5.8.jar",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.8/spark-token-provider-kafka-0-10_2.12-3.5.8.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
    "io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar",
    "io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar",
    "org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar",
]
for j in jars:
    dst = pathlib.Path("/opt/spark/jars") / j.rsplit("/", 1)[1]
    urllib.request.urlretrieve(base + j, dst)
    print("ok", dst)
EOF

ENV PYSPARK_PYTHON=python3 \
    SPARK_HOME=/opt/spark \
    TZ=UTC
WORKDIR /e2e
