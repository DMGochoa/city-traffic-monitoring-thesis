from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener
# Importar funciones explícitamente para evitar conflictos con built-ins de Python
from pyspark.sql.functions import col, expr, from_json, when, window
from pyspark.sql.functions import count as spark_count, max as spark_max, min as spark_min, avg as spark_avg
from pyspark.sql.types import *
from datetime import datetime
import json
import os
import logging
import csv
import time
from delta.pip_utils import configure_spark_with_delta_pip

# Configurar logging
LOG_FILE = "/tmp/spark_processor.log"
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("spark_processor")

class PlateEventProcessor:
    def __init__(self, app_name: str = "PlateEventProcessor"):
        """
        Inicializa el procesador de eventos con Spark
        
        Args:
            app_name: Nombre de la aplicación Spark
        """
        logger.info(f"Inicializando {app_name}...")
        
        # Calcular número óptimo de particiones basado en los núcleos disponibles
        num_cores = os.cpu_count() or 4
        # Usar comparación directa para evitar conflictos con funciones de PySpark
        shuffle_partitions = num_cores * 4
        if shuffle_partitions < 16:
            shuffle_partitions = 16
        logger.info(f"Configurando Spark con {num_cores} núcleos, {shuffle_partitions} particiones de shuffle")
        
        builder = SparkSession.builder \
            .appName(app_name) \
            .config("spark.sql.shuffle.partitions", str(shuffle_partitions)) \
            .config("spark.streaming.stopGracefullyOnShutdown", "true") \
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
            .config("spark.sql.streaming.schemaInference", "true") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .config("spark.streaming.kafka.maxRatePerPartition", "200000") \
            .config("spark.executor.memory", "4g") \
            .config("spark.executor.cores", str(2 if num_cores <= 3 else num_cores - 1)) \
            .config("spark.driver.memory", "4g") \
            .config("spark.sql.streaming.stateStore.providerClass", "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider") \
            .config("spark.streaming.backpressure.enabled", "true") \
            .config("spark.streaming.kafka.consumer.cache.enabled", "true") \
            .config("spark.delta.checkpointRetentionDuration", "1 day") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.files.maxPartitionBytes", "128m") \
            .config("spark.default.parallelism", str(num_cores * 2)) \
            .config("spark.memory.fraction", "0.8") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .config("spark.task.interruption.on.shutdown", "false") \
            .config("spark.streaming.kafka.consumer.poll.ms", "512") \
            .master("local[*]")
            
        self.spark = configure_spark_with_delta_pip(builder).getOrCreate()
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Sesión de Spark inicializada correctamente")
            
        # Schema para los eventos de placas
        self.schema = StructType([
            StructField("plate_number", StringType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField("confidence", DoubleType(), True),
            StructField("latitude", DoubleType(), True),
            StructField("longitude", DoubleType(), True),
            StructField("camera_id", StringType(), True)
        ])
        
        # Mejorar rendimiento con compresión optimizada
        self.spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
        self.spark.conf.set("spark.sql.files.openCostInBytes", "134217728")  # 128MB

        # Ruta para métricas del consumidor (se comparte por volumen /tmp)
        self.consumer_metrics_path = "/tmp/consumer_metrics.csv"

    class _QueryProgressLogger(StreamingQueryListener):
        def __init__(self, output_path: str, consumer_id: int):
            super().__init__()
            self.output_path = output_path
            self.consumer_id = consumer_id
            self._ensure_header()

        def _ensure_header(self):
            if os.path.exists(self.output_path) and os.path.getsize(self.output_path) > 0:
                return
            with open(self.output_path, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow([
                    "timestamp",
                    "consumer_id",
                    "query_name",
                    "batch_id",
                    "num_input_rows",
                    "input_rows_per_second",
                    "processed_rows_per_second",
                    "duration_ms"
                ])

        def onQueryProgress(self, event):
            progress = event.progress
            if isinstance(progress, str):
                try:
                    progress = json.loads(progress)
                except Exception:
                    return

            duration_ms = ""
            if isinstance(progress, dict):
                durations = progress.get("durationMs", {})
                if isinstance(durations, dict):
                    duration_ms = durations.get("addBatch", "")

            with open(self.output_path, 'a', newline='') as f:
                writer = csv.writer(f)
                writer.writerow([
                    progress.get("timestamp", ""),
                    self.consumer_id,
                    progress.get("name", ""),
                    progress.get("batchId", ""),
                    progress.get("numInputRows", ""),
                    progress.get("inputRowsPerSecond", ""),
                    progress.get("processedRowsPerSecond", ""),
                    duration_ms
                ])

    def process_stream(self, bootstrap_servers: str, topic: str, consumer_id: int = 1, total_consumers: int = 1, group_id: str = "plate_processor_group"):
        """
        Procesa el stream de eventos de Kafka
        
        Args:
            bootstrap_servers: Servidores de Kafka
            topic: Topic a consumir
            consumer_id: ID de esta instancia del consumidor
            total_consumers: Total de instancias de consumidores
            group_id: ID del grupo de consumidores para balancear la carga
        """
        # Si no se especificaron, intentar obtener desde variables de entorno
        if not consumer_id or not total_consumers:
            consumer_id = int(os.environ.get('CONSUMER_INSTANCE', '1'))
            total_consumers = int(os.environ.get('TOTAL_CONSUMERS', '1'))

        self.consumer_id = consumer_id
        try:
            self.spark.streams.addListener(self._QueryProgressLogger(self.consumer_metrics_path, consumer_id))
            logger.info(f"Listener de métricas agregado para consumer {consumer_id}")
        except Exception as e:
            logger.warning(f"No se pudo registrar listener de métricas: {e}")
        
        logger.info("="*80)
        logger.info(f"INICIANDO PROCESAMIENTO DE EVENTOS - CONSUMIDOR {consumer_id} DE {total_consumers}")
        logger.info(f"Conectando a Kafka en {bootstrap_servers}")
        logger.info(f"Consumiendo del topic: {topic}")
        logger.info("="*80)
        
        print(f"Iniciando procesamiento de eventos desde {bootstrap_servers} - Consumidor {consumer_id} de {total_consumers}")
        print(f"Consumiendo del topic: {topic}")
        
        # Crear directorios para almacenamiento usando rutas absolutas
        output_dir = "/tmp/processed"
        checkpoint_dir = "/tmp/checkpoint"
        suspicious_dir = f"{output_dir}/suspicious_events"
        stats_dir = f"{output_dir}/statistics"
        raw_events_dir = f"{output_dir}/raw_events"
        
        # Asegurar que los directorios existan con los permisos correctos
        for directory in [output_dir, checkpoint_dir, suspicious_dir, stats_dir, raw_events_dir]:
            try:
                os.makedirs(directory, exist_ok=True)
                # Asegurar permisos de escritura
                os.chmod(directory, 0o777)
                logger.info(f"Directorio creado/verificado: {directory}")
            except Exception as e:
                logger.error(f"Error al crear directorio {directory}: {str(e)}")
        
        # Limpiar directorios de checkpoint y datos para evitar problemas de compatibilidad de esquema
        try:
            import shutil
            # Limpiar checkpoints
            for checkpoint_subdir in [f"{checkpoint_dir}/raw", f"{checkpoint_dir}/suspicious", f"{checkpoint_dir}/stats"]:
                if os.path.exists(checkpoint_subdir):
                    shutil.rmtree(checkpoint_subdir)
                    logger.info(f"Directorio de checkpoint limpiado: {checkpoint_subdir}")
            
            # Limpiar también las tablas de datos para evitar problemas de esquema
            for data_dir in [raw_events_dir, suspicious_dir, stats_dir]:
                if os.path.exists(data_dir):
                    shutil.rmtree(data_dir)
                    os.makedirs(data_dir, exist_ok=True)
                    os.chmod(data_dir, 0o777)
                    logger.info(f"Directorio de datos limpiado y recreado: {data_dir}")
        except Exception as e:
            logger.error(f"Error al limpiar directorios: {str(e)}")

        # Obtener ID del consumidor y total de consumidores
        consumer_id = int(os.environ.get('CONSUMER_ID', '1'))
        total_consumers = int(os.environ.get('TOTAL_CONSUMERS', '1'))
        
        # Crear el DataFrame de streaming desde Kafka con opciones optimizadas
        logger.info(f"Configurando conexión a Kafka Streaming para consumidor {consumer_id} de {total_consumers}...")
        
        # Si hay múltiples consumidores, modificar la lectura para distribuir el trabajo
        if total_consumers > 1:
            # Usar una configuración de grupo para balanceo entre consumidores
            logger.info(f"Usando group.id: {group_id} para balanceo de carga entre {total_consumers} consumidores")
            
            df = self.spark \
                .readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", bootstrap_servers) \
                .option("subscribe", topic) \
                .option("startingOffsets", "earliest") \
                .option("kafka.fetch.min.bytes", "1048576") \
                .option("kafka.fetch.max.wait.ms", "500") \
                .option("maxOffsetsPerTrigger", f"{500000 // total_consumers}") \
                .option("failOnDataLoss", "false") \
                .option("kafka.max.partition.fetch.bytes", "20971520") \
                .option("kafka.group.id", group_id) \
                .option("minPartitions", str(os.cpu_count() or 4)) \
                .option("fetchOffset.numRetries", "8") \
                .load()
        else:
            # Configuración original para un solo consumidor
            df = self.spark \
                .readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", bootstrap_servers) \
                .option("subscribe", topic) \
                .option("startingOffsets", "earliest") \
                .option("kafka.fetch.min.bytes", "1048576") \
                .option("kafka.fetch.max.wait.ms", "500") \
                .option("maxOffsetsPerTrigger", "500000") \
                .option("failOnDataLoss", "false") \
                .option("kafka.max.partition.fetch.bytes", "20971520") \
                .option("minPartitions", str(os.cpu_count() or 4)) \
                .option("fetchOffset.numRetries", "8") \
                .load()
            
        # Parsear los valores JSON a columnas con mejor manejo de errores
        logger.info("Definiendo esquema de datos...")
        parsed_df = df.select(
            expr("key"),
            expr("offset"),
            expr("timestamp"),
            from_json(
                expr("CASE WHEN value IS NULL THEN '{}' ELSE CAST(value AS STRING) END"), 
                self.schema, 
                {"mode": "PERMISSIVE"}
            ).alias("parsed_value")
        ).select(
            col("key"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
            col("parsed_value.*")
        )
        
        # No usar persist() con DataFrames de streaming antes de definir consultas
        # En lugar de eso, reutilizamos el DataFrame directamente
        
        # Crear tabla temporal para consultas SQL si es necesario
        # No podemos crear tablas temporales con DataFrames de streaming directamente
        
        # Identificar eventos sospechosos (confianza < 0.7)
        suspicious_df = parsed_df.filter(col("confidence") < 0.7)
        
        # Calcular estadísticas por ventana de tiempo
        stats_df = parsed_df \
            .withWatermark("timestamp", "1 minute") \
            .groupBy(
                window("timestamp", "30 seconds", "10 seconds"),
                "camera_id"
            ) \
            .agg(
                spark_count("*").alias("total_events"),
                spark_avg("confidence").alias("avg_confidence"),
                spark_count(when(col("confidence") < 0.7, True)).alias("suspicious_events")
                # Eliminado el campo last_event_timestamp para evitar conflictos de esquema
            )
        
        # Función para registrar métricas de procesamiento
        def process_batch(batch_df, batch_id):
            # Evita cálculos costosos para batches grandes
            # Usar count() puede ser muy costoso para DataFrames grandes
            batch_size_approx = batch_df.rdd.countApprox(timeout=1000, confidence=0.9)
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            logger.info(f"Batch {batch_id}: Procesando aproximadamente {batch_size_approx} eventos a las {timestamp}")

            if os.getenv("HEAVY_PROCESSING", "0") == "1":
                heavy_sleep_ms = int(os.getenv("HEAVY_SLEEP_MS", "200"))
                try:
                    _ = batch_df.select(expr("count(*) as cnt")).collect()
                except Exception as e:
                    logger.warning(f"Error en procesamiento pesado (count): {e}")
                if heavy_sleep_ms > 0:
                    time.sleep(heavy_sleep_ms / 1000.0)
            
            # Realizar análisis más detallado solo para batches pequeños o cuando sea necesario
            if "confidence" in batch_df.columns and batch_id % 10 == 0:  # Analizar cada 10 batches
                # Definir explícitamente todas las funciones de Spark SQL para evitar conflictos con built-ins de Python
                from pyspark.sql.functions import avg as spark_avg, min as spark_min
                from pyspark.sql.functions import max as spark_max, count as spark_count
                from pyspark.sql.functions import when as spark_when, col as spark_col
                
                # Calcular métricas usando muestreo para conjuntos grandes
                sample_ratio = 0.1 if batch_size_approx > 10000 else 1.0
                sample_df = batch_df.sample(fraction=sample_ratio) if sample_ratio < 1.0 else batch_df
                
                try:
                    # Usar las funciones con el prefijo spark_ para evitar conflictos
                    metrics = sample_df.agg(
                        spark_avg("confidence").alias("avg_confidence"),
                        spark_min("confidence").alias("min_confidence"),
                        spark_max("confidence").alias("max_confidence"),
                        spark_count(spark_when(spark_col("confidence") < 0.7, True)).alias("suspicious")
                    ).collect()[0]
                    
                    logger.info(f"Métricas - Confianza media: {metrics['avg_confidence']:.4f}, "
                              f"Mín: {metrics['min_confidence']:.4f}, "
                              f"Máx: {metrics['max_confidence']:.4f}, "
                              f"Sospechosos: {metrics['suspicious']}")
                except Exception as e:
                    logger.warning(f"No se pudieron calcular métricas detalladas: {e}")
            
        logger.info("Iniciando queries de streaming...")
            
        # Seleccionar solo las columnas necesarias para el esquema de eventos raw
        raw_write_df = parsed_df.select(
            "plate_number", "timestamp", "confidence", "latitude", "longitude", "camera_id"
        )
        
        # Escribir eventos raw usando Delta Lake con optimizaciones
        raw_query = raw_write_df \
            .writeStream \
            .format("delta") \
            .foreachBatch(process_batch) \
            .outputMode("append") \
            .option("path", raw_events_dir) \
            .option("checkpointLocation", f"{checkpoint_dir}/raw") \
            .option("mergeSchema", "true") \
            .option("overwriteSchema", "true") \
            .option("compression", "snappy") \
            .option("maxFilesPerTrigger", 10) \
            .trigger(processingTime='10 seconds') \
            .start()  # Optimizado: Limitar archivos por trigger y aumentado a 10 segundos para dar más tiempo
        logger.info(f"Query de eventos raw iniciada - Escribiendo en {raw_events_dir}")
            
        # Seleccionar solo las columnas necesarias para el esquema de eventos sospechosos
        suspicious_write_df = suspicious_df.select(
            "plate_number", "timestamp", "confidence", "latitude", "longitude", "camera_id"
        )
        
        # Escribir eventos sospechosos
        suspicious_query = suspicious_write_df \
            .writeStream \
            .format("delta") \
            .outputMode("append") \
            .option("path", suspicious_dir) \
            .option("checkpointLocation", f"{checkpoint_dir}/suspicious") \
            .option("overwriteSchema", "true") \
            .option("compression", "snappy") \
            .trigger(processingTime='5 seconds') \
            .start()
        logger.info(f"Query de eventos sospechosos iniciada - Escribiendo en {suspicious_dir}")
            
        # Escribir estadísticas
        stats_query = stats_df \
            .writeStream \
            .format("delta") \
            .outputMode("complete") \
            .option("path", stats_dir) \
            .option("checkpointLocation", f"{checkpoint_dir}/stats") \
            .option("overwriteSchema", "true") \
            .option("compression", "snappy") \
            .trigger(processingTime='5 seconds') \
            .start()
        logger.info(f"Query de estadísticas iniciada - Escribiendo en {stats_dir}")
            
        # Mostrar métricas en consola
        metrics_query = parsed_df \
            .withWatermark("timestamp", "10 seconds") \
            .groupBy(window("timestamp", "5 seconds")) \
            .agg(
                spark_count("*").alias("events_count"),
                spark_min("confidence").alias("min_confidence"),
                spark_avg("confidence").alias("avg_confidence")
            ) \
            .writeStream \
            .outputMode("complete") \
            .format("console") \
            .option("truncate", False) \
            .option("numRows", 10) \
            .trigger(processingTime='5 seconds') \
            .start()
        logger.info("Query de métricas en consola iniciada")
        
        logger.info("Todas las queries iniciadas correctamente")
        logger.info("Esperando por la terminación de los streams...")
        
        # Esperar por la terminación
        spark_queries = [raw_query, suspicious_query, stats_query, metrics_query]
        for query in spark_queries:
            query.awaitTermination()
        logger.info("Terminación de todas las queries")
            
    def query_processed_data(self, query_type="stats", limit=10):
        """
        Consulta los datos procesados para análisis
        
        Args:
            query_type: Tipo de consulta (stats, suspicious, raw)
            limit: Límite de filas a retornar
        """
        base_path = "/tmp/processed"
        
        if query_type == "stats":
            path = f"{base_path}/statistics"
            return self.spark.read.format("delta").load(path).limit(limit)
        elif query_type == "suspicious":
            path = f"{base_path}/suspicious_events"
            return self.spark.read.format("delta").load(path).limit(limit)
        else:
            path = f"{base_path}/raw_events"
            return self.spark.read.format("delta").load(path).limit(limit)

    def stop(self):
        """Detiene la sesión de Spark"""
        if self.spark:
            logger.info("Deteniendo sesión de Spark...")
            self.spark.stop()
            logger.info("Sesión de Spark detenida correctamente")
