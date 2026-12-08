# docker/api.Dockerfile (simplificado)
FROM bitnami/spark:3.5.0
USER root

RUN apt-get update && \
    apt-get install -y python3-pip && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

ENV PYTHONPATH="$PYTHONPATH:/app/src" \
    SPARK_LOCAL_IP=0.0.0.0 \
    SPARK_DRIVER_BIND_ADDRESS=0.0.0.0 \
    SPARK_SUBMIT_OPTIONS="--conf spark.hadoop.fs.defaultFS=file:///"

RUN mkdir -p /tmp/spark-warehouse /tmp/processed/raw_events /tmp/processed/suspicious_events /tmp/processed/statistics && \
    chmod -R 777 /tmp/spark-warehouse /tmp/processed

WORKDIR /app
COPY src/ src/
COPY config/ config/

EXPOSE 8000
CMD ["uvicorn", "src.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
