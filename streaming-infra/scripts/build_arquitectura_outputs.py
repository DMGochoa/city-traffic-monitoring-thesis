"""
Genera diagramas y tablas que describen la arquitectura y el diseño
experimental del objetivo 1 (infraestructura de captura y procesamiento por
flujos). Salida bajo arquitectura/ en la raíz del proyecto.

Los valores se transcriben literalmente de los archivos fuente:
    docker-compose.yml
    docker/{producer,consumer,api}.Dockerfile
    src/producer/main.py
    src/consumer/spark_processor.py
    src/models/plate_event.py
    requirements.txt
"""

from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ARQ_DIR = PROJECT_ROOT / "docs"
DIAG_DIR = ARQ_DIR / "diagramas"
TAB_DIR = ARQ_DIR / "tablas"

# Paleta por capa (consistente entre diagramas)
COLOR_CAPTURA = "#4C72B0"        # azul
COLOR_TRANSPORTE = "#DD8452"     # naranja
COLOR_PROCESAMIENTO = "#55A868"  # verde
COLOR_PERSISTENCIA = "#C44E52"   # rojo
COLOR_CONSULTA = "#8172B3"       # morado
COLOR_OBS = "#7F7F7F"            # gris
COLOR_BG = "#F2F2F2"             # gris claro fondo

plt.rcParams.update(
    {
        "font.size": 11,
        "axes.titlesize": 14,
        "axes.labelsize": 11,
        "legend.fontsize": 10,
        "figure.dpi": 110,
        "savefig.dpi": 200,
        "savefig.bbox": "tight",
    }
)


# ---------------------------------------------------------------------------
# Utilidades de dibujo
# ---------------------------------------------------------------------------

def _box(ax, x, y, w, h, text, color, text_color="white", fontsize=10, bold=True):
    patch = FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.04,rounding_size=0.08",
        linewidth=1.2,
        edgecolor="black",
        facecolor=color,
    )
    ax.add_patch(patch)
    ax.text(
        x + w / 2, y + h / 2, text,
        ha="center", va="center",
        color=text_color, fontsize=fontsize,
        fontweight="bold" if bold else "normal",
    )


def _arrow(ax, x1, y1, x2, y2, color="black", style="->,head_width=4,head_length=6", lw=1.5, ls="-"):
    arrow = FancyArrowPatch(
        (x1, y1), (x2, y2),
        arrowstyle=style,
        color=color,
        linewidth=lw,
        linestyle=ls,
        mutation_scale=12,
    )
    ax.add_patch(arrow)


def _legend_box(ax, items, x, y, w, h):
    patch = FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.04",
        linewidth=0.8,
        edgecolor="black",
        facecolor="white",
    )
    ax.add_patch(patch)
    line_h = h / (len(items) + 1)
    ax.text(x + 0.1, y + h - line_h * 0.6, "Leyenda", fontsize=10, fontweight="bold")
    for i, (color, label) in enumerate(items, start=1):
        cy = y + h - line_h * (i + 0.6)
        ax.add_patch(FancyBboxPatch(
            (x + 0.1, cy - 0.07), 0.25, 0.14,
            boxstyle="round,pad=0.01",
            linewidth=0.6, edgecolor="black", facecolor=color,
        ))
        ax.text(x + 0.45, cy, label, fontsize=9, va="center")


# ---------------------------------------------------------------------------
# Tablas
# ---------------------------------------------------------------------------

def tabla_servicios_docker() -> pd.DataFrame:
    rows = [
        ("zookeeper", "confluentinc/cp-zookeeper:latest", "22181:2181",
         "Coordinación de metadatos del broker Kafka."),
        ("kafka", "confluentinc/cp-kafka:latest", "9092:9092, 29092:29092",
         "Broker de mensajería; aloja el topic plate-events (3 particiones, replicación 1)."),
        ("producer", "build: docker/producer.Dockerfile", "—",
         "Genera eventos sintéticos PlateEvent y los publica en Kafka. Escalable."),
        ("consumer", "build: docker/consumer.Dockerfile (sobre bitnami/spark:3.5.0)", "4040 (dinámico)",
         "Aplicación Spark Structured Streaming con cuatro queries paralelas. Escalable."),
        ("api", "build: docker/api.Dockerfile (sobre bitnami/spark:3.5.0)", "8000:8000",
         "Servicio FastAPI/uvicorn para consulta de los datos procesados (lectura sobre Delta)."),
        ("thrift-server", "bitnami/spark:3.5.0", "10001:10001",
         "HiveServer2/Thrift para acceso SQL externo al catálogo Delta."),
        ("loki", "grafana/loki:2.9.7", "3100:3100",
         "Agregador de logs estructurados de los contenedores."),
        ("promtail", "grafana/promtail:latest", "—",
         "Agente recolector que envía logs locales al servicio Loki."),
        ("grafana", "grafana/grafana:latest", "3000:3000",
         "Panel de visualización de logs y métricas (datasource: Loki)."),
    ]
    return pd.DataFrame(rows, columns=["Servicio", "Imagen", "Puertos (host:contenedor)", "Propósito"])


def tabla_configuracion_kafka() -> pd.DataFrame:
    rows = [
        ("KAFKA_BROKER_ID", "1", "Identificador del broker (despliegue single-node)."),
        ("KAFKA_NUM_PARTITIONS", "3", "Particiones por defecto en topics nuevos; habilita paralelismo en consumidores."),
        ("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1", "Replicación mínima (un solo broker)."),
        ("KAFKA_ZOOKEEPER_CONNECT", "zookeeper:2181", "Conexión al servicio de coordinación."),
        ("KAFKA_ADVERTISED_LISTENERS",
         "PLAINTEXT://kafka:29092, PLAINTEXT_HOST://localhost:9092",
         "Listener intra-red Docker (29092) y externo desde el host (9092)."),
        ("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
         "PLAINTEXT:PLAINTEXT, PLAINTEXT_HOST:PLAINTEXT",
         "Mapeo de protocolos (sin TLS en entorno de prueba)."),
        ("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT",
         "Listener usado para comunicación entre brokers."),
        ("Topic", "plate-events", "Topic único de eventos; nombre fijado en src/producer/main.py."),
    ]
    return pd.DataFrame(rows, columns=["Parámetro", "Valor", "Justificación"])


def tabla_configuracion_producer() -> pd.DataFrame:
    rows = [
        ("bootstrap_servers", "kafka:29092",
         "Endpoint del broker (red interna Docker)."),
        ("value_serializer", "json.dumps(...).encode('utf-8')",
         "Serialización JSON UTF-8 del evento PlateEvent."),
        ("key_serializer", "str.encode",
         "Clave: número de placa, distribuye eventos entre particiones por hash."),
        ("batch_size", "131072 (128 KB)",
         "Lote grande para reducir número de round-trips."),
        ("linger_ms", "20",
         "Espera de hasta 20 ms para llenar batches antes de enviar."),
        ("buffer_memory", "67108864 (64 MB)",
         "Memoria local para acumular registros antes de enviarlos."),
        ("compression_type", "lz4",
         "Compresión con menor latencia que snappy."),
        ("request_timeout_ms", "30000",
         "Tiempo máximo para que el broker responda a una solicitud."),
        ("retry_backoff_ms", "500",
         "Espera entre reintentos ante error transitorio."),
        ("max_block_ms", "60000",
         "Tiempo máximo de bloqueo si el buffer está lleno."),
    ]
    return pd.DataFrame(rows, columns=["Parámetro", "Valor", "Función"])


def tabla_configuracion_spark() -> pd.DataFrame:
    rows = [
        ("SparkSession", "spark.master", "local[*]", "Uso de todos los núcleos disponibles del host."),
        ("SparkSession", "spark.executor.memory", "4g", "Memoria por executor."),
        ("SparkSession", "spark.driver.memory", "4g", "Memoria del driver Spark."),
        ("SparkSession", "spark.sql.shuffle.partitions", "max(num_cores × 4, 16)",
         "Particiones de shuffle calculadas dinámicamente."),
        ("SparkSession", "spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
         "Conector Kafka para Structured Streaming."),
        ("SparkSession", "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension",
         "Habilita el catálogo y operaciones Delta."),
        ("SparkSession", "spark.streaming.backpressure.enabled", "true",
         "Adaptación automática del consumo al ritmo de procesamiento."),
        ("SparkSession", "spark.serializer", "KryoSerializer",
         "Serializador binario rápido."),
        ("Lectura Kafka", "maxOffsetsPerTrigger", "500000 / TOTAL_CONSUMERS",
         "Backpressure dinámico inversamente proporcional al número de consumidores."),
        ("Lectura Kafka", "kafka.fetch.min.bytes", "1048576",
         "Tamaño mínimo de fetch (1 MB) para reducir frecuencia de polls."),
        ("Lectura Kafka", "kafka.max.partition.fetch.bytes", "20971520",
         "Tamaño máximo por partición y fetch (20 MB)."),
        ("Lectura Kafka", "startingOffsets", "earliest",
         "Procesa desde el inicio del topic en cada ejecución."),
        ("Stream raw_events", "trigger", "processingTime='10 seconds'",
         "Persiste todos los eventos en Delta cada 10 s, modo append."),
        ("Stream suspicious", "filter / trigger", "confidence < 0.7 / 5 s",
         "Filtra eventos sospechosos y los persiste cada 5 s, modo append."),
        ("Stream statistics", "window / trigger", "30 s sliding / 10 s hop / 5 s",
         "Ventana deslizante con watermark de 1 min, agregaciones por camera_id, modo complete."),
        ("Stream console", "window / trigger", "5 s / 5 s",
         "Métricas en consola para monitorización en vivo, modo complete."),
    ]
    return pd.DataFrame(rows, columns=["Ámbito", "Parámetro", "Valor", "Función"])


def tabla_esquema_plate_event() -> pd.DataFrame:
    rows = [
        ("plate_number", "string",
         "Formato AAA-0000 a ZZZ-9999 (placa ecuatoriana)",
         "ABC-1234",
         "Usado como clave Kafka."),
        ("timestamp", "datetime (ISO-8601)",
         "Instante de captura del evento",
         "2026-03-01T17:28:12.345",
         "Watermark de Spark para ventanas temporales."),
        ("confidence", "float",
         "Rango [0.75, 1.00]",
         "0.83",
         "Confianza simulada del reconocimiento."),
        ("latitude", "float",
         "Rango [-4.5, 1.5] (Ecuador continental)",
         "-0.18",
         "Coordenada geográfica de la cámara."),
        ("longitude", "float",
         "Rango [-81.0, -75.0] (Ecuador continental)",
         "-78.47",
         "Coordenada geográfica de la cámara."),
        ("camera_id", "string",
         "Formato CAM_NNN, N = 001..100",
         "CAM_042",
         "Identificador de la cámara emisora; clave de agregación."),
    ]
    return pd.DataFrame(
        rows,
        columns=["Campo", "Tipo", "Dominio", "Ejemplo", "Uso en el pipeline"],
    )


def tabla_matriz_experimental() -> pd.DataFrame:
    rows = [
        ("Productores", "3 (fijo)",
         "Tres instancias del contenedor producer escaladas con docker-compose; el rate total se reparte equitativamente."),
        ("Consumidores", "1, 2, 3",
         "Tres configuraciones; las particiones del topic se rebalancean entre consumidores del mismo group.id."),
        ("Tasas objetivo (ev/s)",
         "1, 10, 100, 500, 1 000, 5 000, 10 000, 20 000, 25 000, 50 000, 75 000",
         "Barrido geométrico de 11 puntos definido en RATES_TO_TEST."),
        ("Duración por tasa", "60 s",
         "Constante TEST_DURATION en src/producer/main.py."),
        ("Experimento B (baseline)",
         "batch_size=16 KB, linger_ms=5, snappy, flush() por segundo",
         "Configuración inicial del productor previa a optimización."),
        ("Experimento C (optimizado)",
         "batch_size=128 KB, linger_ms=20, lz4, sin flush() en el bucle",
         "Configuración aplicada en la versión actual de src/producer/main.py."),
        ("Variables medidas",
         "throughput, success_rate, lag, CPU, memoria, batch_avg/min/max_time",
         "Recolectadas por producer en CSVs bajo data/results/."),
        ("Identificador",
         "EXPERIMENT_ID (uuid corto)",
         "Permite trazabilidad de cada ejecución y consolidación posterior."),
    ]
    return pd.DataFrame(rows, columns=["Variable", "Valor", "Comentario"])


# ---------------------------------------------------------------------------
# Diagramas
# ---------------------------------------------------------------------------

def fig_arquitectura_general() -> None:
    fig, ax = plt.subplots(figsize=(13, 7))
    ax.set_xlim(0, 16)
    ax.set_ylim(0, 9)
    ax.set_axis_off()

    # Banda de capas (fondo tenue)
    ax.add_patch(FancyBboxPatch((0.2, 1.6), 15.6, 5.2,
                                boxstyle="round,pad=0.05",
                                linewidth=0, facecolor=COLOR_BG, alpha=0.5))

    # Etiquetas de capa (arriba)
    layer_titles = [
        ("CAPTURA", 1.8, COLOR_CAPTURA),
        ("TRANSPORTE", 5.4, COLOR_TRANSPORTE),
        ("PROCESAMIENTO", 9.0, COLOR_PROCESAMIENTO),
        ("PERSISTENCIA", 12.6, COLOR_PERSISTENCIA),
        ("CONSULTA", 15.1, COLOR_CONSULTA),
    ]
    for title, x, color in layer_titles:
        ax.text(x, 7.1, title, ha="center", fontsize=11,
                fontweight="bold", color=color)

    # Capa de captura
    _box(ax, 0.4, 4.4, 2.8, 1.2, "Generador\nPlateEvent\n(EventGenerator)", COLOR_CAPTURA, fontsize=9)
    _box(ax, 0.4, 2.6, 2.8, 1.2, "Cliente\nkafka-python\n(Productor)", COLOR_CAPTURA, fontsize=9)
    ax.text(1.8, 6.0, "3 instancias\nescalables", ha="center", fontsize=8.5, style="italic")

    # Capa de transporte
    _box(ax, 4.0, 4.4, 2.8, 1.2, "Apache Kafka\nBroker (single-node)", COLOR_TRANSPORTE, fontsize=9)
    _box(ax, 4.0, 2.6, 2.8, 1.2, "Topic\nplate-events\n(3 particiones)", COLOR_TRANSPORTE, fontsize=9)
    ax.text(5.4, 6.0, "Zookeeper\ncoordina", ha="center", fontsize=8.5, style="italic")

    # Capa de procesamiento
    _box(ax, 7.6, 5.2, 2.8, 1.0, "Spark 3.5.0\nStructured Streaming", COLOR_PROCESAMIENTO, fontsize=9)
    _box(ax, 7.6, 3.8, 2.8, 1.0, "4 streams paralelos\n(raw / suspicious /\nstats / console)", COLOR_PROCESAMIENTO, fontsize=8.5)
    _box(ax, 7.6, 2.4, 2.8, 1.0, "Backpressure dinámica\nmaxOffsets/Trigger\n/ TOTAL_CONSUMERS", COLOR_PROCESAMIENTO, fontsize=8.5)
    ax.text(9.0, 6.5, "1..3 instancias\nescalables", ha="center", fontsize=8.5, style="italic")

    # Capa de persistencia
    _box(ax, 11.2, 5.0, 2.8, 1.1, "Delta Lake\nraw_events", COLOR_PERSISTENCIA, fontsize=9)
    _box(ax, 11.2, 3.6, 2.8, 1.1, "Delta Lake\nsuspicious_events", COLOR_PERSISTENCIA, fontsize=9)
    _box(ax, 11.2, 2.2, 2.8, 1.1, "Delta Lake\nstatistics", COLOR_PERSISTENCIA, fontsize=9)

    # Capa de consulta (arriba a la derecha)
    _box(ax, 14.4, 5.0, 1.4, 1.1, "FastAPI\n:8000", COLOR_CONSULTA, fontsize=8.5)
    _box(ax, 14.4, 3.6, 1.4, 1.1, "Hive\nThrift\n:10001", COLOR_CONSULTA, fontsize=8.5)

    # Banda inferior: observabilidad
    ax.add_patch(FancyBboxPatch((0.2, 0.2), 15.6, 1.2,
                                boxstyle="round,pad=0.05",
                                linewidth=1, edgecolor=COLOR_OBS, facecolor="white"))
    ax.text(0.5, 1.05, "Observabilidad", fontsize=10, fontweight="bold", color=COLOR_OBS)
    _box(ax, 5.0, 0.4, 2.0, 0.8, "Promtail\n(agente)", COLOR_OBS, fontsize=9)
    _box(ax, 7.5, 0.4, 2.0, 0.8, "Loki :3100\n(logs)", COLOR_OBS, fontsize=9)
    _box(ax, 10.0, 0.4, 2.0, 0.8, "Grafana :3000\n(panel)", COLOR_OBS, fontsize=9)

    # Flechas inter-capa
    _arrow(ax, 3.2, 5.0, 4.0, 5.0)
    _arrow(ax, 3.2, 3.2, 4.0, 3.2)
    _arrow(ax, 6.8, 5.0, 7.6, 5.7)
    _arrow(ax, 6.8, 3.2, 7.6, 4.3)
    _arrow(ax, 10.4, 5.7, 11.2, 5.5)
    _arrow(ax, 10.4, 4.3, 11.2, 4.1)
    _arrow(ax, 10.4, 2.9, 11.2, 2.7)
    _arrow(ax, 14.0, 5.5, 14.4, 5.5)
    _arrow(ax, 14.0, 4.1, 14.4, 4.1)

    # Observabilidad: flechas
    _arrow(ax, 7.0, 1.2, 7.5, 1.0, color=COLOR_OBS, ls="--")
    _arrow(ax, 9.5, 1.0, 10.0, 1.0, color=COLOR_OBS, ls="--")

    ax.set_title("Arquitectura lógica del pipeline de procesamiento por flujos",
                 fontsize=14, pad=12)

    fig.savefig(DIAG_DIR / "fig_arquitectura_general.png")
    plt.close(fig)


def fig_despliegue_docker() -> None:
    fig, ax = plt.subplots(figsize=(13, 7))
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 9)
    ax.set_axis_off()

    # Grupo 1: Data plane
    ax.add_patch(FancyBboxPatch((0.3, 5.0), 4.4, 3.6,
                                boxstyle="round,pad=0.08",
                                linewidth=1.2, edgecolor=COLOR_TRANSPORTE,
                                facecolor="white"))
    ax.text(2.5, 8.3, "Plano de datos (mensajería)", ha="center",
            fontsize=11, fontweight="bold", color=COLOR_TRANSPORTE)
    _box(ax, 0.6, 6.3, 1.8, 1.4, "zookeeper\n:22181", COLOR_TRANSPORTE, fontsize=9)
    _box(ax, 2.7, 6.3, 1.8, 1.4, "kafka\n:9092, :29092", COLOR_TRANSPORTE, fontsize=9)
    ax.text(2.5, 5.6, "topic: plate-events  (3 particiones, RF=1)",
            ha="center", fontsize=9, style="italic")

    # Grupo 2: Procesamiento
    ax.add_patch(FancyBboxPatch((5.0, 5.0), 5.8, 3.6,
                                boxstyle="round,pad=0.08",
                                linewidth=1.2, edgecolor=COLOR_PROCESAMIENTO,
                                facecolor="white"))
    ax.text(7.9, 8.3, "Plano de procesamiento", ha="center",
            fontsize=11, fontweight="bold", color=COLOR_PROCESAMIENTO)
    _box(ax, 5.3, 6.3, 1.6, 1.4, "producer\n(×3)", COLOR_CAPTURA, fontsize=9)
    _box(ax, 7.1, 6.3, 1.6, 1.4, "consumer\n(×1..3)\n:4040 din.", COLOR_PROCESAMIENTO, fontsize=8.5)
    _box(ax, 8.9, 6.3, 1.6, 1.4, "api\n:8000", COLOR_CONSULTA, fontsize=9)
    ax.text(7.9, 5.6, "thrift-server :10001  (HiveServer2)",
            ha="center", fontsize=9, style="italic")

    # Grupo 3: Observabilidad
    ax.add_patch(FancyBboxPatch((11.1, 5.0), 2.7, 3.6,
                                boxstyle="round,pad=0.08",
                                linewidth=1.2, edgecolor=COLOR_OBS,
                                facecolor="white"))
    ax.text(12.45, 8.3, "Observabilidad", ha="center",
            fontsize=11, fontweight="bold", color=COLOR_OBS)
    _box(ax, 11.3, 6.7, 2.3, 0.9, "grafana :3000", COLOR_OBS, fontsize=9)
    _box(ax, 11.3, 5.7, 2.3, 0.9, "loki :3100", COLOR_OBS, fontsize=9)
    _box(ax, 11.3, 5.0, 2.3, 0.5, "promtail (agente)", COLOR_OBS, fontsize=8.5, bold=False)

    # Volúmenes (parte inferior)
    ax.add_patch(FancyBboxPatch((0.3, 1.6), 13.5, 2.8,
                                boxstyle="round,pad=0.08",
                                linewidth=1.0, edgecolor="black",
                                facecolor=COLOR_BG, alpha=0.4))
    ax.text(0.6, 4.1, "Volúmenes bind-mount (host → contenedor)",
            fontsize=11, fontweight="bold")
    vol_lines = [
        "./data/kafka/                  →  /var/lib/kafka/data            (broker persistence)",
        "./data/zookeeper/{data,log}    →  /var/lib/zookeeper/{data,log}  (cluster state)",
        "./data/results/                →  /tmp                            (CSVs de métricas)",
        "./data/processed/              →  /tmp/processed                  (tablas Delta)",
        "./data/spark-checkpoint/       →  /tmp/checkpoint                 (state stores)",
        "./data/grafana/                →  /var/lib/grafana                (dashboards persistentes)",
        "./config/                      →  configs de loki, promtail y grafana",
    ]
    for i, line in enumerate(vol_lines):
        ax.text(0.6, 3.7 - i * 0.30, line, fontsize=9, family="monospace")

    # Red
    ax.text(7.0, 0.7,
            "Red bridge interna creada por docker-compose; cada servicio resuelve a los demás por su nombre (kafka, zookeeper, ...).",
            ha="center", fontsize=9, style="italic")

    ax.set_title("Vista de despliegue: servicios docker-compose, puertos publicados y volúmenes",
                 fontsize=13, pad=10)

    fig.savefig(DIAG_DIR / "fig_despliegue_docker.png")
    plt.close(fig)


def fig_streams_spark() -> None:
    fig, ax = plt.subplots(figsize=(15, 8.5))
    ax.set_xlim(0, 16)
    ax.set_ylim(0, 9)
    ax.set_axis_off()

    # Fuente
    _box(ax, 5.5, 7.5, 5.0, 1.2,
         "Apache Kafka — topic plate-events\n3 particiones · group.id: spark-processing-group",
         COLOR_TRANSPORTE, fontsize=9.5)
    ax.text(8.0, 6.9, "readStream.format(\"kafka\")  +  from_json(value, PlateEvent)",
            ha="center", fontsize=9, style="italic")

    # Branch points (centros en 2.0, 5.7, 9.5, 13.5)
    branches = [
        (0.4, "Stream 1 — Raw events",
         "writeStream.format(\"delta\")\nmaxOffsetsPerTrigger\n  = 500000 / N\ntrigger = 10 s\noutputMode = append",
         "Delta:\n/tmp/processed/raw_events"),
        (4.1, "Stream 2 — Suspicious",
         "filter(confidence < 0.7)\ntrigger = 5 s\noutputMode = append",
         "Delta:\n/tmp/processed/suspicious_events"),
        (7.9, "Stream 3 — Statistics",
         "withWatermark(\"1 min\")\nwindow(30 s, 10 s)\ngroupBy(camera_id)\ncount/avg(confidence)\ntrigger = 5 s\noutputMode = complete",
         "Delta:\n/tmp/processed/statistics"),
        (11.9, "Stream 4 — Console",
         "window(5 s)\nagg(count, min, avg)\ntrigger = 5 s\noutputMode = complete",
         "Console\n(monitorización en vivo)"),
    ]

    sink_colors = [COLOR_PERSISTENCIA, COLOR_PERSISTENCIA, COLOR_PERSISTENCIA, COLOR_OBS]

    for (x, title, body, sink), sc in zip(branches, sink_colors):
        cx = x + 1.8  # centro de la caja
        # Flecha desde Kafka
        _arrow(ax, 8.0, 7.5, cx, 5.9)
        # Caja de la lógica del stream
        _box(ax, x, 3.4, 3.6, 2.5, f"{title}\n\n{body}",
             COLOR_PROCESAMIENTO, fontsize=8.5)
        # Flecha al sink
        _arrow(ax, cx, 3.4, cx, 2.5)
        # Sink
        _box(ax, x, 1.3, 3.6, 1.2, sink, sc, fontsize=9)

    ax.set_title("Estructura de las cuatro queries de Spark Structured Streaming",
                 fontsize=14, pad=12)
    ax.text(8.0, 0.5,
            "Modo micro-batch  ·  state store HDFSBackedStateStoreProvider  ·  checkpoints en /tmp/checkpoint/{raw, suspicious, stats}",
            ha="center", fontsize=9, style="italic")

    fig.savefig(DIAG_DIR / "fig_streams_spark.png")
    plt.close(fig)


def fig_modelo_datos() -> None:
    fig, ax = plt.subplots(figsize=(12, 6.5))
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 7.5)
    ax.set_axis_off()

    # Caja izquierda: esquema
    _box(ax, 0.4, 1.2, 4.8, 5.2, "", "white", text_color="black")
    ax.text(2.8, 6.0, "PlateEvent (@dataclass)", ha="center",
            fontsize=12, fontweight="bold")
    schema_lines = [
        ("plate_number", "str", "AAA-0000..ZZZ-9999"),
        ("timestamp", "datetime", "ISO-8601"),
        ("confidence", "float", "[0.75, 1.00]"),
        ("latitude", "float", "[-4.5, 1.5]"),
        ("longitude", "float", "[-81.0, -75.0]"),
        ("camera_id", "str", "CAM_001..CAM_100"),
    ]
    for i, (name, typ, dom) in enumerate(schema_lines):
        y = 5.3 - i * 0.65
        ax.text(0.7, y, name, fontsize=10, family="monospace", fontweight="bold")
        ax.text(2.5, y, typ, fontsize=10, family="monospace", color=COLOR_CAPTURA)
        ax.text(3.5, y, dom, fontsize=9, family="monospace", color="dimgray")

    # Flecha horizontal
    _arrow(ax, 5.3, 3.8, 6.5, 3.8)

    # Caja central: JSON
    _box(ax, 6.5, 2.7, 2.4, 2.2,
         "JSON UTF-8\n\nPlateEvent.to_dict()\n+ json.dumps()", COLOR_TRANSPORTE, fontsize=10)
    _arrow(ax, 8.9, 3.8, 10.0, 3.8)

    # Caja derecha: parsed DF / Delta
    _box(ax, 10.0, 2.7, 1.8, 2.2,
         "Spark DataFrame\n(from_json + schema)\n→ Delta Lake", COLOR_PERSISTENCIA, fontsize=9)

    # Pies
    ax.text(2.8, 0.7,
            "Definición Python\nsrc/models/plate_event.py",
            ha="center", fontsize=9, style="italic")
    ax.text(7.7, 0.7,
            "Mensaje Kafka\nkey: plate_number  ·  value: JSON",
            ha="center", fontsize=9, style="italic")
    ax.text(10.9, 0.7,
            "Tabla Delta tipada\n(StructType en spark_processor.py)",
            ha="center", fontsize=9, style="italic")

    ax.set_title("Modelo de datos: del dataclass Python al esquema Delta",
                 fontsize=13, pad=10)

    fig.savefig(DIAG_DIR / "fig_modelo_datos.png")
    plt.close(fig)


def fig_diseno_experimento() -> None:
    fig, ax = plt.subplots(figsize=(13, 7.5))
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 9)
    ax.set_axis_off()

    # Caja productores
    _box(ax, 0.4, 4.4, 2.6, 1.4, "3 productores\n(NUM_PRODUCERS=3)\nrate ÷ 3", COLOR_CAPTURA, fontsize=10)
    ax.text(1.7, 6.1, "Cada productor barre 11 tasas", ha="center",
            fontsize=9, style="italic")

    # Caja Kafka
    _box(ax, 3.6, 4.4, 2.4, 1.4, "Kafka\nplate-events\n(3 particiones)", COLOR_TRANSPORTE, fontsize=10)

    # Cajas consumers (tres configuraciones apiladas)
    configs = [(7.0, "1C", "1 consumer\n(3 part. → 1)"),
               (9.6, "2C", "2 consumers\n(3 part. → 2/1)"),
               (12.2, "3C", "3 consumers\n(3 part. → 1/1/1)")]
    for x, _, label in configs:
        _box(ax, x - 0.9, 4.4, 1.8, 1.4, label, COLOR_PROCESAMIENTO, fontsize=9)

    # Flechas
    _arrow(ax, 3.0, 5.1, 3.6, 5.1)
    for x, _, _ in configs:
        _arrow(ax, 6.0, 5.1, x - 0.9, 5.1)

    # Barrido de tasas (debajo de productores)
    ax.add_patch(FancyBboxPatch((0.4, 2.0), 5.6, 1.8,
                                boxstyle="round,pad=0.05",
                                linewidth=1, edgecolor="black", facecolor=COLOR_BG))
    ax.text(3.2, 3.55, "Barrido de tasas (60 s c/u)", ha="center", fontsize=10, fontweight="bold")
    rates_str = "1 · 10 · 100 · 500 · 1 000 · 5 000 · 10 000 ·\n20 000 · 25 000 · 50 000 · 75 000  ev/s"
    ax.text(3.2, 2.6, rates_str, ha="center", fontsize=10, family="monospace")

    # Experimentos B y C (debajo de consumers)
    ax.add_patch(FancyBboxPatch((6.1, 2.0), 7.4, 1.8,
                                boxstyle="round,pad=0.05",
                                linewidth=1, edgecolor="black", facecolor=COLOR_BG))
    ax.text(9.8, 3.55, "Dos configuraciones del productor",
            ha="center", fontsize=10, fontweight="bold")
    ax.text(7.7, 2.95, "Exp. B (baseline)", fontsize=9.5, fontweight="bold", color="dimgray")
    ax.text(7.7, 2.5, "batch=16 KB · linger=5 ms\nsnappy · flush() por segundo",
            fontsize=8.5, family="monospace")
    ax.text(11.4, 2.95, "Exp. C (optimizado)", fontsize=9.5, fontweight="bold", color=COLOR_PROCESAMIENTO)
    ax.text(11.4, 2.5, "batch=128 KB · linger=20 ms\nlz4 · sin flush() bloqueante",
            fontsize=8.5, family="monospace")

    # Variables medidas
    ax.add_patch(FancyBboxPatch((0.4, 0.2), 13.1, 1.4,
                                boxstyle="round,pad=0.05",
                                linewidth=1, edgecolor=COLOR_PERSISTENCIA, facecolor="white"))
    ax.text(0.6, 1.3, "Variables medidas (por productor, 1 s de resolución):",
            fontsize=10, fontweight="bold", color=COLOR_PERSISTENCIA)
    ax.text(0.6, 0.7,
            "throughput  ·  success_rate  ·  lag  ·  CPU%  ·  memory_used_mb  ·  batch_avg/min/max_time"
            "      →   data/results/performance_results_*.csv",
            fontsize=9.5, family="monospace")

    # Conteo total
    ax.text(13.6, 7.3,
            "11 tasas × 3 configs × 2 exp.\n= 66 corridas\n66 × 60 s ≈ 66 min netos",
            ha="right", fontsize=9.5, style="italic",
            bbox=dict(boxstyle="round,pad=0.4", facecolor="white", edgecolor="black"))

    ax.set_title("Diseño experimental — barrido factorial 3P × {1, 2, 3}C × B/C",
                 fontsize=14, pad=12)

    fig.savefig(DIAG_DIR / "fig_diseno_experimento.png")
    plt.close(fig)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    DIAG_DIR.mkdir(parents=True, exist_ok=True)
    TAB_DIR.mkdir(parents=True, exist_ok=True)

    tables = {
        "servicios_docker.csv": tabla_servicios_docker(),
        "configuracion_kafka.csv": tabla_configuracion_kafka(),
        "configuracion_producer.csv": tabla_configuracion_producer(),
        "configuracion_spark.csv": tabla_configuracion_spark(),
        "esquema_plate_event.csv": tabla_esquema_plate_event(),
        "matriz_experimental.csv": tabla_matriz_experimental(),
    }
    for name, df in tables.items():
        df.to_csv(TAB_DIR / name, index=False)

    fig_arquitectura_general()
    fig_despliegue_docker()
    fig_streams_spark()
    fig_modelo_datos()
    fig_diseno_experimento()

    print("=== Tablas generadas ===")
    for name, df in tables.items():
        print(f"  tab/   {name}  ({len(df)} filas)")
    print("\n=== Diagramas generados ===")
    for p in sorted(DIAG_DIR.glob("*.png")):
        print(f"  diag/  {p.name}")


if __name__ == "__main__":
    main()
