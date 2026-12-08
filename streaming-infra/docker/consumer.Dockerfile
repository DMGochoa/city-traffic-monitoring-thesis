FROM bitnami/spark:3.5.0

USER root

# Instalar dependencias del sistema
RUN apt-get update && \
    apt-get install -y python3-pip wget libsnappy-dev && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Configuración de Spark
ENV SPARK_MASTER_URL="local[*]"
ENV SPARK_DRIVER_MEMORY="1g"
ENV SPARK_EXECUTOR_MEMORY="1g"
ENV SPARK_EXECUTOR_CORES="2"
ENV SPARK_PYTHON="/usr/bin/python3"

# Descargar el paquete de Kafka para Spark y sus dependencias
RUN wget https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar -P /opt/bitnami/spark/jars/ && \
    wget https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.0/kafka-clients-3.5.0.jar -P /opt/bitnami/spark/jars/ && \
    wget https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar -P /opt/bitnami/spark/jars/ && \
    wget https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/spark-token-provider-kafka-0-10_2.12-3.5.0.jar -P /opt/bitnami/spark/jars/ && \
    wget https://repo1.maven.org/maven2/org/apache/spark/spark-streaming-kafka-0-10_2.12/3.5.0/spark-streaming-kafka-0-10_2.12-3.5.0.jar -P /opt/bitnami/spark/jars/

# Copiar archivos de requerimientos e instalar dependencias
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Crear directorios necesarios
RUN mkdir -p /tmp/processed/raw_events \
    /tmp/processed/suspicious_events \
    /tmp/processed/statistics \
    /tmp/checkpoint/raw \
    /tmp/checkpoint/suspicious \
    /tmp/checkpoint/stats

# Asegurar permisos correctos
RUN chmod -R 777 /tmp/processed /tmp/checkpoint

# Copiar el código fuente y configuración
COPY src/ src/
COPY config/ config/

# Ejecutar el consumidor
CMD ["python", "-m", "src.consumer.main"]