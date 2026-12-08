FROM python:3.11-slim

# Instalar dependencias del sistema necesarias para python-snappy
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    libsnappy-dev \
    liblz4-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt python-snappy lz4

# Crear directorios para resultados
RUN mkdir -p /tmp

COPY src/ src/
COPY config/ config/

CMD ["python", "-m", "src.producer.main"]