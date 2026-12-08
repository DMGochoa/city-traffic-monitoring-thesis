# Dockerfile para sensor standalone
FROM nvidia/cuda:12.2.0-runtime-ubuntu22.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 python3-pip python3-venv git wget curl ca-certificates tesseract-ocr libglib2.0-0 libsm6 libxext6 libxrender1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt ./requirements.txt
RUN pip3 install --upgrade pip && pip3 install -r requirements.txt

# Copiar solo el módulo necesario (ajustar si se requiere todo)
COPY src ./src
COPY configs ./configs
COPY models ./models
COPY data/raw ./data/raw

ENV PYTHONPATH=/app

CMD ["python3", "-m", "src.main"]
