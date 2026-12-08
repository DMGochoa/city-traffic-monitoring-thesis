import json
import os
import time
import csv
import sys
from datetime import datetime
import logging
from typing import Dict, Any, List
import threading
import signal
import uuid
import psutil

from kafka import KafkaProducer
from kafka.errors import KafkaError

from .generator import EventGenerator

# Configuración del experimento
KAFKA_TOPIC = "plate-events"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TEST_DURATION = 60  # Duración de cada prueba en segundos
RATES_TO_TEST = [1, 10, 100, 500, 1000, 5000, 10000, 20000, 25000, 50000, 75000]
RESULTS_FILE = "/tmp/performance_results.csv"
NUM_PRODUCERS = int(os.getenv("NUM_PRODUCERS", "1"))  # Número total de producers en ejecución
PRODUCER_INSTANCE = int(os.getenv("PRODUCER_INSTANCE", "1"))  # ID de esta instancia de producer (1, 2, 3, etc.)
RESULTS_FILE_PER_PRODUCER = f"/tmp/performance_results_producer_{PRODUCER_INSTANCE}.csv"
DETAILED_METRICS_FILE = "/tmp/detailed_metrics.csv"
LOG_FILE = "/tmp/performance_experiment.log"
EXPERIMENT_ID = os.getenv("EXPERIMENT_ID", str(uuid.uuid4())[:8])  # Identificador único para el experimento
NUM_CONSUMERS = int(os.getenv("TOTAL_CONSUMERS", "1"))  # Obtener número de consumidores desde variable de entorno

# Perfiles del productor usados en la tesis (Objetivo 1):
#   B = línea de base, C = optimizada. Se elige con PRODUCER_PROFILE (por defecto C).
PRODUCER_PROFILES = {
    "B": {"batch_size": 16384, "linger_ms": 5, "compression_type": "snappy", "flush_every_second": True},
    "C": {"batch_size": 131072, "linger_ms": 20, "compression_type": "lz4", "flush_every_second": False},
}
PRODUCER_PROFILE = os.getenv("PRODUCER_PROFILE", "C").upper()
if PRODUCER_PROFILE not in PRODUCER_PROFILES:
    raise ValueError(f"PRODUCER_PROFILE debe ser B o C, no {PRODUCER_PROFILE!r}")
PROFILE = PRODUCER_PROFILES[PRODUCER_PROFILE]


# Configurar logging con formato más detallado
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - [%(name)s] - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)

# Obtener logger específico
logger = logging.getLogger("performance_test")
logger.setLevel(logging.INFO)

def log_system_info():
    """Registra información del sistema al inicio del experimento"""
    try:
        mem = psutil.virtual_memory()
        cpu_count = psutil.cpu_count()
        cpu_freq = psutil.cpu_freq()
        
        logger.info("-" * 80)
        logger.info("INFORMACIÓN DEL SISTEMA:")
        logger.info(f"CPU: {cpu_count} núcleos, Frecuencia actual: {cpu_freq.current if cpu_freq else 'Desconocido'} MHz")
        logger.info(f"Memoria: Total={mem.total / (1024**3):.2f} GB, Disponible={mem.available / (1024**3):.2f} GB")
        logger.info(f"Sistema Operativo: {sys.platform}")
        logger.info(f"Python: {sys.version}")
        logger.info(f"CONFIGURACIÓN DE INSTANCIA:")
        logger.info(f"Producer Instance: {PRODUCER_INSTANCE} de {NUM_PRODUCERS}")
        logger.info(f"Consumers Totales: {NUM_CONSUMERS}")
        logger.info("-" * 80)
    except Exception as e:
        logger.warning(f"No se pudo obtener información completa del sistema: {e}")

def create_producer() -> KafkaProducer:
    """Crea y retorna un productor de Kafka configurado"""
    logger.info(f"Creando productor Kafka con perfil {PRODUCER_PROFILE}: {PROFILE}")
    
    # Parámetros optimizados para alta carga
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=str.encode,
        batch_size=PROFILE["batch_size"],
        linger_ms=PROFILE["linger_ms"],
        buffer_memory=67108864,  # 64MB de buffer
        request_timeout_ms=30000,  # 30 segundos de timeout
        retry_backoff_ms=500,  # Tiempo entre reintentos
        max_block_ms=60000,  # 60 segundos máximo de bloqueo
        compression_type=PROFILE["compression_type"],
    )
    
    logger.info("Productor Kafka creado correctamente")
    return producer

class MetricCollector:
    """Clase para recolectar y gestionar métricas detalladas"""
    def __init__(self):
        self.metrics_history = []
        self.start_time = time.time()
        
    def add_metric_point(self, rate: int, metrics: Dict[str, int], detailed_info: Dict = None):
        """Añade un punto de métricas a la historia"""
        elapsed = time.time() - self.start_time
        success_rate = (metrics['events_sent'] / metrics['events_expected']) * 100 if metrics['events_expected'] > 0 else 0
        
        # Añadir información del sistema
        try:
            cpu_percent = psutil.cpu_percent(interval=0.1)
            mem_info = psutil.virtual_memory()
            mem_percent = mem_info.percent
            mem_used_mb = mem_info.used / (1024 * 1024)
        except:
            cpu_percent = 0
            mem_percent = 0
            mem_used_mb = 0
            
        metric_point = {
            'timestamp': datetime.now().isoformat(),
            'elapsed_seconds': round(elapsed, 2),
            'rate': rate,
            'generated': metrics['events_generated'],
            'sent': metrics['events_sent'],
            'expected': metrics['events_expected'],
            'success_rate': round(success_rate, 2),
            'cpu_percent': cpu_percent,
            'memory_percent': mem_percent,
            'memory_used_mb': round(mem_used_mb, 2)
        }
        
        # Añadir información detallada si está disponible
        if detailed_info:
            metric_point.update(detailed_info)
            
        self.metrics_history.append(metric_point)
        return metric_point
        
    def save_detailed_metrics(self, filename: str):
        """Guarda las métricas detalladas en un archivo CSV (modo APPEND)"""
        if not self.metrics_history:
            logger.warning("No hay métricas detalladas para guardar")
            return
            
        try:
            # Verificar si el archivo existe para escribir el header solo si es nuevo
            file_exists = os.path.exists(filename) and os.path.getsize(filename) > 0
            
            # Obtener encabezados de todas las columnas posibles
            fieldnames = set()
            for point in self.metrics_history:
                fieldnames.update(point.keys())
            
            # Asegurar que el número de consumidores esté en las métricas
            fieldnames.add('num_consumers')
            fieldnames_list = list(fieldnames)
            
            with open(filename, 'a', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames_list)
                
                # Escribir header solo si el archivo no existe o está vacío
                if not file_exists:
                    writer.writeheader()
                    
                for point in self.metrics_history:
                    # Agregar el número de consumidores a cada punto de métricas
                    point['num_consumers'] = NUM_CONSUMERS
                    writer.writerow(point)
            logger.info(f"Métricas detalladas guardadas en {filename}")
        except Exception as e:
            logger.error(f"Error al guardar métricas detalladas: {e}")

# Instancia global del recolector de métricas
metric_collector = MetricCollector()

def on_success(generator: EventGenerator, record_metadata):
    """Callback para mensajes enviados exitosamente"""
    generator.update_sent_events()

def on_error(exc):
    """Callback para errores al enviar mensajes"""
    logger.error(f"Error al enviar mensaje: {exc}")
    # Podemos incrementar un contador de errores si lo necesitamos

def metrics_reporter(generator: EventGenerator, stop_event: threading.Event, rate: int):
    """Hilo que reporta métricas periódicamente"""
    last_log_time = time.time()
    last_detailed_time = time.time()
    log_interval = 5  # Loguear cada 5 segundos
    detailed_interval = 1  # Recolectar métricas detalladas cada segundo
    
    while not stop_event.is_set():
        generator.update_expected_events()
        metrics = generator.get_metrics()
        
        # Actualizar indicador en consola
        throughput = metrics['events_sent'] / (time.time() - generator.start_time) if generator.start_time else 0
        print(f"\rTasa: {rate} ev/s | Generados: {metrics['events_generated']}, "
              f"Enviados: {metrics['events_sent']}, "
              f"Esperados: {metrics['events_expected']} | "
              f"Efectivo: {throughput:.2f} ev/s", end='')
        
        # Recolectar métricas detalladas cada segundo
        now = time.time()
        if now - last_detailed_time >= detailed_interval:
            # Calcular throughput y lag
            elapsed = now - generator.start_time if generator.start_time else 0
            throughput = metrics['events_sent'] / elapsed if elapsed > 0 else 0
            lag = metrics['events_expected'] - metrics['events_sent']
            lag_percent = (lag / metrics['events_expected']) * 100 if metrics['events_expected'] > 0 else 0
            
            detailed_info = {
                'throughput': round(throughput, 2),
                'lag': lag,
                'lag_percent': round(lag_percent, 2)
            }
            
            # Añadir al historial de métricas
            metric_collector.add_metric_point(rate, metrics, detailed_info)
            last_detailed_time = now
        
        # Guardar métricas en log cada X segundos
        if now - last_log_time >= log_interval:
            success_rate = (metrics['events_sent'] / metrics['events_expected']) * 100 if metrics['events_expected'] > 0 else 0
            throughput = metrics['events_sent'] / (now - generator.start_time) if generator.start_time else 0
            lag = metrics['events_expected'] - metrics['events_sent']
            
            logger.info(f"MÉTRICAS | Tasa: {rate} ev/s | "
                      f"Generados: {metrics['events_generated']} | "
                      f"Enviados: {metrics['events_sent']} | "
                      f"Esperados: {metrics['events_expected']} | "
                      f"Éxito: {success_rate:.2f}% | "
                      f"Throughput: {throughput:.2f} ev/s | "
                      f"Lag: {lag} eventos")
                      
            # Log de recursos del sistema
            try:
                cpu_percent = psutil.cpu_percent()
                mem = psutil.virtual_memory()
                logger.info(f"RECURSOS | CPU: {cpu_percent:.1f}% | "
                          f"Memoria: {mem.percent:.1f}% | "
                          f"Usada: {mem.used/(1024**3):.2f}GB | "
                          f"Disponible: {mem.available/(1024**3):.2f}GB")
            except Exception as e:
                logger.warning(f"No se pudo obtener información de recursos: {e}")
                
            last_log_time = now
            
        time.sleep(0.5)  # Hacer más responsivo el hilo

def run_performance_test(rate: int) -> Dict[str, int]:
    """
    Ejecuta una prueba de rendimiento para una tasa específica de eventos
    
    Args:
        rate: Tasa de eventos por segundo a probar (tasa TOTAL entre todos los producers)
        
    Returns:
        Dict con las métricas finales de la prueba
    """
    # Calcular la tasa que debe generar ESTA instancia de producer
    my_rate = rate // NUM_PRODUCERS
    remaining = rate % NUM_PRODUCERS
    
    # Si hay un resto, las primeras instancias generan 1 evento más
    if PRODUCER_INSTANCE <= remaining:
        my_rate += 1
    
    # Inicializar componentes
    logger.info("="*80)
    logger.info(f"INICIANDO PRUEBA DE RENDIMIENTO")
    logger.info(f"Producer Instance: {PRODUCER_INSTANCE}/{NUM_PRODUCERS}")
    logger.info(f"Tasa TOTAL objetivo: {rate} eventos/segundo")
    logger.info(f"Tasa para ESTA instancia: {my_rate} eventos/segundo")
    logger.info(f"ID de experimento: {EXPERIMENT_ID}")
    logger.info(f"Duración objetivo: {TEST_DURATION} segundos")
    logger.info("-"*80)
    
    # Monitorear recursos al inicio
    try:
        cpu_percent = psutil.cpu_percent(interval=1)
        mem = psutil.virtual_memory()
        logger.info(f"RECURSOS INICIALES | CPU: {cpu_percent:.1f}% | "
                  f"Memoria: {mem.percent:.1f}% | "
                  f"Disponible: {mem.available/(1024**3):.2f}GB")
    except Exception as e:
        logger.warning(f"No se pudo obtener información de recursos iniciales: {e}")
    
    # Crear componentes de la prueba
    generator = EventGenerator(my_rate)  # Usar la tasa de esta instancia
    producer = create_producer()
    stop_event = threading.Event()
    
    # Iniciar hilo de métricas
    logger.info("Iniciando hilo de monitorización de métricas...")
    metrics_thread = threading.Thread(target=metrics_reporter, args=(generator, stop_event, my_rate), daemon=True)
    metrics_thread.start()
    
    print(f"\n[Producer {PRODUCER_INSTANCE}/{NUM_PRODUCERS}] Iniciando prueba con {my_rate} eventos/segundo (de {rate} total) por {TEST_DURATION} segundos...")
    generator.reset_metrics()
    
    # Variables para control de lotes y estadísticas
    start_time = time.time()
    batch_count = 0
    total_batch_time = 0
    min_batch_time = float('inf')
    max_batch_time = 0
    
    try:
        while time.time() - start_time < TEST_DURATION:
            batch_start = time.time()
            events_this_second = 0
            batch_count += 1
            
            # Generar eventos para este segundo (usar my_rate, no rate)
            while events_this_second < my_rate and time.time() - start_time < TEST_DURATION:
                event = generator.generate_plate_event()
                future = producer.send(
                    KAFKA_TOPIC,
                    key=event.plate_number,
                    value=event.to_dict()
                )
                # Usar lambda con argumento para pasar el generador
                future.add_callback(lambda m, g=generator: on_success(g, m)).add_errback(on_error)
                events_this_second += 1
                
                # Optimizar distribución de eventos según la tasa
                if my_rate < 100:
                    # Distribuir uniformemente para tasas bajas
                    time.sleep(1.0 / my_rate)
                elif my_rate < 1000 and events_this_second % 100 == 0:
                    # Para tasas medias, pequeñas pausas cada 100 eventos
                    time.sleep(0.001)
                elif events_this_second % 5000 == 0:
                    # Para tasas altas, verificar tiempo y hacer mini-pausa cada 5000 eventos
                    elapsed_in_second = time.time() - batch_start
                    if elapsed_in_second < 0.9:  # Si aún no estamos cerca del segundo
                        time.sleep(0.0005)  # Micro-sleep para liberar CPU
            
            # Registrar tiempo del batch
            # Perfil B: flush() sincrónico una vez por segundo.
            # Perfil C: sin flush() bloqueante — el hilo I/O interno de Kafka envía
            # los batches de forma asíncrona; flush() solo al cerrar el producer.
            if PROFILE["flush_every_second"]:
                producer.flush()
            batch_end = time.time()
            batch_time = batch_end - batch_start
            
            # Actualizar estadísticas de batches
            total_batch_time += batch_time
            min_batch_time = min(min_batch_time, batch_time)
            max_batch_time = max(max_batch_time, batch_time)
            
            # Log cada 10 segundos con estadísticas de batches
            elapsed_total = batch_end - start_time
            if int(elapsed_total) % 10 == 0 and int(elapsed_total) > 0:
                batch_avg = total_batch_time / batch_count if batch_count > 0 else 0
                logger.info(f"ESTADÍSTICAS DE BATCHES | "
                          f"Promedio: {batch_avg:.6f}s | "
                          f"Min: {min_batch_time:.6f}s | "
                          f"Max: {max_batch_time:.6f}s | "
                          f"Transcurrido: {elapsed_total:.2f}s")
            
            # Esperar para completar el segundo si es necesario
            elapsed = batch_end - batch_start
            if elapsed < 1.0:
                time.sleep(1.0 - elapsed)
            
    except Exception as e:
        logger.error(f"Error durante la prueba: {e}", exc_info=True)
        print(f"\nError durante la prueba: {e}")
    finally:
        # Detener componentes y obtener resultados finales
        end_time = time.time()
        test_duration = end_time - start_time
        logger.info(f"Finalizando prueba - Instancia {PRODUCER_INSTANCE}/{NUM_PRODUCERS} - Tasa: {my_rate} ev/s (de {rate} total) después de {test_duration:.2f} segundos")
        
        stop_event.set()
        print("\nEsperando a que finalice la recopilación de métricas...")
        metrics_thread.join(timeout=5)
        producer.close()
    
    # Registrar métricas finales y recursos
    final_metrics = generator.get_metrics()
    if final_metrics['events_expected'] < final_metrics['events_sent']:
        final_metrics['events_expected'] = final_metrics['events_sent']
    success_rate = (final_metrics['events_sent'] / final_metrics['events_expected']) * 100 if final_metrics['events_expected'] > 0 else 0
    throughput = final_metrics['events_sent'] / test_duration if test_duration > 0 else 0
    lag = final_metrics['events_expected'] - final_metrics['events_sent']
    
    # Añadir estadísticas de batches y recursos a las métricas finales
    batch_stats = {
        'batch_count': batch_count,
        'batch_avg_time': total_batch_time / batch_count if batch_count > 0 else 0,
        'batch_min_time': min_batch_time if min_batch_time != float('inf') else 0,
        'batch_max_time': max_batch_time,
        'test_duration': test_duration
    }
    
    try:
        cpu_percent = psutil.cpu_percent(interval=0.5)
        mem = psutil.virtual_memory()
        resource_stats = {
            'final_cpu_percent': cpu_percent,
            'final_mem_percent': mem.percent,
            'final_mem_used_gb': mem.used/(1024**3)
        }
    except:
        resource_stats = {}
    
    # Log detallado con todos los datos finales
    logger.info("="*80)
    logger.info(f"RESULTADOS FINALES - Producer {PRODUCER_INSTANCE}/{NUM_PRODUCERS}")
    logger.info(f"Tasa TOTAL: {rate} eventos/segundo | Tasa de esta instancia: {my_rate} ev/s")
    logger.info(f"Eventos generados: {final_metrics['events_generated']}")
    logger.info(f"Eventos enviados: {final_metrics['events_sent']}")
    logger.info(f"Eventos esperados: {final_metrics['events_expected']}")
    logger.info(f"Ratio de éxito: {success_rate:.2f}%")
    logger.info(f"Throughput efectivo: {throughput:.2f} ev/s")
    logger.info(f"Lag (eventos): {lag}")
    logger.info(f"Duración real: {test_duration:.2f} segundos")
    
    if resource_stats:
        logger.info(f"CPU Final: {resource_stats.get('final_cpu_percent', 0):.1f}% | "
                  f"Memoria: {resource_stats.get('final_mem_percent', 0):.1f}% | "
                  f"Memoria usada: {resource_stats.get('final_mem_used_gb', 0):.2f}GB")
                  
    logger.info(f"Batches: {batch_stats['batch_count']} | "
              f"Tiempo promedio: {batch_stats['batch_avg_time']:.6f}s | "
              f"Min: {batch_stats['batch_min_time']:.6f}s | "
              f"Max: {batch_stats['batch_max_time']:.6f}s")
    logger.info("="*80)
    
    # Mostrar resultados en consola
    print(f"\n[Producer {PRODUCER_INSTANCE}/{NUM_PRODUCERS}] Resultados para {my_rate} ev/s (de {rate} total):")
    print(f"  • Eventos generados: {final_metrics['events_generated']}")
    print(f"  • Eventos enviados: {final_metrics['events_sent']}")
    print(f"  • Eventos esperados: {final_metrics['events_expected']}")
    print(f"  • Ratio de éxito: {success_rate:.2f}%")
    print(f"  • Throughput efectivo: {throughput:.2f} ev/s")
    print(f"  • Duración real: {test_duration:.2f} segundos")
    
    # Extender las métricas con la información detallada
    final_metrics.update({
        'throughput': throughput,
        'success_rate': success_rate,
        'test_duration': test_duration,
        'lag': lag,
        **batch_stats,
        **(resource_stats or {})
    })
    
    return final_metrics

def _append_result_row(file_path: str, rate: int, metrics: Dict[str, Any]):
    """Append a single result row to a CSV file, creating headers if needed."""
    file_exists = os.path.exists(file_path) and os.path.getsize(file_path) > 0
    with open(file_path, 'a', newline='') as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow([
                'Experiment_ID', 'Rate', 'Generated', 'Sent', 'Expected',
                'Success_Rate', 'Throughput', 'Test_Duration',
                'Lag', 'Timestamp', 'Num_Consumers', 'Num_Producers', 'Producer_Instance'
            ])
        success_rate = metrics.get('success_rate', 0)
        if 'success_rate' not in metrics and metrics['events_expected'] > 0:
            success_rate = (metrics['events_sent'] / metrics['events_expected']) * 100
        writer.writerow([
            EXPERIMENT_ID,
            rate,
            metrics['events_generated'],
            metrics['events_sent'],
            metrics['events_expected'],
            f"{success_rate:.2f}%",
            f"{metrics.get('throughput', 0):.2f}",
            f"{metrics.get('test_duration', 0):.2f}",
            metrics.get('lag', 0),
            datetime.now().isoformat(),
            NUM_CONSUMERS,
            NUM_PRODUCERS,
            PRODUCER_INSTANCE
        ])

def save_results(rate: int, metrics: Dict[str, Any]):
    """
    Guarda los resultados de las pruebas en archivos CSV
    
    Args:
        rate: Tasa probada
        metrics: Diccionario de métricas para la tasa
    
    NOTA: Siempre se guarda un CSV por producer; la instancia 1 además actualiza el CSV consolidado.
    """
    # Guardar resumen por producer (modo APPEND)
    try:
        _append_result_row(RESULTS_FILE_PER_PRODUCER, rate, metrics)
        logger.info(f"Resultados guardados en {RESULTS_FILE_PER_PRODUCER}")
    except Exception as e:
        logger.error(f"Error al guardar resultados en CSV: {e}")

    # Guardar resumen consolidado solo en la instancia 1
    if PRODUCER_INSTANCE == 1:
        try:
            _append_result_row(RESULTS_FILE, rate, metrics)
            logger.info(f"Resultados consolidados guardados en {RESULTS_FILE}")
        except Exception as e:
            logger.error(f"Error al guardar resultados consolidados: {e}")
    
    # Guardar métricas detalladas 
    try:
        metric_collector.save_detailed_metrics(DETAILED_METRICS_FILE)
    except Exception as e:
        logger.error(f"Error al guardar métricas detalladas: {e}")

def main():
    """Función principal que ejecuta las pruebas de rendimiento"""
    try:
        logger.info("="*80)
        logger.info(f"INICIANDO EXPERIMENTO DE PRUEBA DE RENDIMIENTO - ID: {EXPERIMENT_ID}")
        logger.info(f"Fecha/Hora: {datetime.now().isoformat()}")
        logger.info(f"Tasas a probar: {RATES_TO_TEST}")
        logger.info(f"Duración de cada prueba: {TEST_DURATION} segundos")
        logger.info(f"Conectado a Kafka en {KAFKA_BOOTSTRAP_SERVERS}")
        logger.info(f"Archivos de resultados:")
        logger.info(f"  - Resumen: {RESULTS_FILE}")
        logger.info(f"  - Detallado: {DETAILED_METRICS_FILE}")
        logger.info(f"  - Log: {LOG_FILE}")
        logger.info("="*80)
        
        # Registrar información del sistema al inicio
        log_system_info()
        
        # Información en consola
        print(f"Iniciando experimento de rendimiento - ID: {EXPERIMENT_ID}")
        print(f"Conectado a Kafka en {KAFKA_BOOTSTRAP_SERVERS}")
        print(f"Tasas a probar: {RATES_TO_TEST}")
        print(f"Resultados se guardarán en {RESULTS_FILE}")
        results = []
        
        # Registrar un manejador para señales para guardar resultados antes de terminar
        def handle_signal(signum, frame):
            sig_name = "SIGTERM" if signum == signal.SIGTERM else "SIGINT"
            logger.warning(f"\nRecibido {sig_name}, guardando resultados y terminando...")
            print(f"\nRecibido {sig_name}, guardando resultados y terminando...")
            
            if results:
                for rate, metrics in results:
                    save_results(rate, metrics)
                logger.info("Resultados parciales guardados")
                print("\nResultados parciales guardados")
            
            # Guardar métricas detalladas incluso si no hay resultados completos
            try:
                metric_collector.save_detailed_metrics(DETAILED_METRICS_FILE)
                logger.info(f"Métricas detalladas guardadas en {DETAILED_METRICS_FILE}")
            except Exception as e:
                logger.error(f"Error al guardar métricas detalladas: {e}")
                
            logger.info("="*80)
            logger.info("EXPERIMENTO INTERRUMPIDO")
            logger.info("="*80)
            exit(0)
            
        signal.signal(signal.SIGTERM, handle_signal)
        signal.signal(signal.SIGINT, handle_signal)
        
        # Ejecutar las pruebas para cada tasa configurada
        try:
            for i, rate in enumerate(RATES_TO_TEST):
                logger.info(f"PRUEBA {i+1}/{len(RATES_TO_TEST)}: {rate} eventos/segundo")
                print(f"\nPRUEBA {i+1}/{len(RATES_TO_TEST)}: {rate} eventos/segundo")
                
                # Ejecutar la prueba para esta tasa
                metrics = run_performance_test(rate)
                results.append((rate, metrics))
                
                # Guardar resultados después de cada prueba para no perder datos
                save_results(rate, metrics)
                logger.info(f"Resultados actualizados")
                
                # Añadir una pausa entre pruebas (mayor para tasas altas)
                if i < len(RATES_TO_TEST) - 1:  # No esperar después de la última prueba
                    pause_time = 5 if rate < 1000 else 15 if rate < 10000 else 30
                    logger.info(f"Esperando {pause_time} segundos antes de la siguiente prueba...")
                    print(f"Esperando {pause_time} segundos antes de la siguiente prueba...")
                    time.sleep(pause_time)  # Pausa entre pruebas
            
            # Informe final
            logger.info("="*80)
            logger.info("EXPERIMENTO COMPLETADO EXITOSAMENTE")
            logger.info(f"ID de experimento: {EXPERIMENT_ID}")
            logger.info(f"Tasas probadas: {[r for r, _ in results]}")
            logger.info(f"Resultados guardados en {RESULTS_FILE}")
            logger.info(f"Métricas detalladas guardadas en {DETAILED_METRICS_FILE}")
            logger.info("="*80)
            
            print(f"\nExperimento completado exitosamente.")
            print(f"Resultados guardados en {RESULTS_FILE}")
            print(f"Métricas detalladas en {DETAILED_METRICS_FILE}")
            
        except Exception as e:
            logger.error(f"Error durante las pruebas: {e}", exc_info=True)
            print(f"\nError durante las pruebas: {e}")
            if results:
                save_results(rate, metrics)
                logger.info(f"Resultados parciales guardados")
                print(f"\nResultados parciales guardados")
            
            # Guardar métricas detalladas aunque haya errores
            metric_collector.save_detailed_metrics(DETAILED_METRICS_FILE)
            logger.info(f"Métricas detalladas guardadas en {DETAILED_METRICS_FILE}")
            
    except Exception as e:
        logger.error(f"Error fatal en la inicialización del experimento: {e}", exc_info=True)
        print(f"\nError fatal: {e}")
        
    finally:
        logger.info("Finalizando experimento de rendimiento")

if __name__ == "__main__":
    main()
