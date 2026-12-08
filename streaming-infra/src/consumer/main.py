import os
import yaml
from .spark_processor import PlateEventProcessor

def load_config(config_path: str) -> dict:
    """Carga la configuración desde el archivo YAML"""
    with open(config_path, 'r') as f:
        return yaml.safe_load(f)

def main():
    """Función principal del consumidor"""
    processor = None
    try:
        # Cargar configuración
        config = load_config('config/kafka.yml')
        kafka_config = config.get('kafka', {})
        
        bootstrap_servers = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', kafka_config.get('bootstrap_servers', 'kafka:29092'))
        topic = kafka_config.get('topic', 'plate-events')
        
        # Obtener ID del consumidor y total de consumidores desde variables de entorno
        consumer_id = int(os.environ.get('CONSUMER_INSTANCE', '1'))
        total_consumers = int(os.environ.get('TOTAL_CONSUMERS', '1'))
        group_id = os.environ.get('CONSUMER_GROUP_ID', 'plate_processor_group')
        
        # Inicializar el procesador de Spark con identificación única
        processor = PlateEventProcessor(app_name=f"PlateEventProcessor_{consumer_id}")
        
        print(f"Iniciando procesamiento de eventos desde {bootstrap_servers}")
        print(f"Consumidor #{consumer_id} de {total_consumers}")
        print(f"Grupo de consumidores: {group_id}")
        print(f"Consumiendo del topic: {topic}")
        
        # Iniciar el procesamiento del stream con información de escalado
        processor.process_stream(bootstrap_servers, topic, consumer_id, total_consumers, group_id)
        
    except KeyboardInterrupt:
        print("\nDeteniendo el procesador...")
    except Exception as e:
        print(f"Error: {str(e)}")
        import traceback
        traceback.print_exc()
    finally:
        if processor is not None:
            try:
                processor.stop()
                print("Procesador detenido.")
            except Exception as e:
                print(f"Error al detener el procesador: {str(e)}")

if __name__ == "__main__":
    main()