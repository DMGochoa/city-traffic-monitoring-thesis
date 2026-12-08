from fastapi import APIRouter
from pyspark.sql import SparkSession
from delta.pip_utils import configure_spark_with_delta_pip
import logging

# Configurar logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Inicializar Spark con configuración mejorada
builder = SparkSession.builder \
    .appName("PlateEventsAPI") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse") \
    .config("spark.driver.host", "localhost") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .master("local[*]")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Configurar las rutas base para los datos
RAW_EVENTS_PATH = "/tmp/processed/raw_events"
SUSPICIOUS_EVENTS_PATH = "/tmp/processed/suspicious_events"
STATISTICS_PATH = "/tmp/processed/statistics"

# Crear el router principal
router = APIRouter()

# Importar todos los sub-routers
from .health import router as health_router
from .events import router as events_router
from .statistics import router as statistics_router
from .diagnostics import router as diagnostics_router

# Incluir los sub-routers
router.include_router(health_router, tags=["health"])
router.include_router(events_router, prefix="/events", tags=["events"])
router.include_router(statistics_router, prefix="/statistics", tags=["statistics"])
router.include_router(diagnostics_router, prefix="/test", tags=["diagnostics"])