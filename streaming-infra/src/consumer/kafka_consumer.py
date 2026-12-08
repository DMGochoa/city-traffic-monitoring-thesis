import json
from typing import Dict, Any, Callable
from kafka import KafkaConsumer
from ..models.plate_event import PlateEvent
from datetime import datetime

class PlateEventConsumer:
    def __init__(self, bootstrap_servers: str, topic: str, group_id: str):
        """
        Inicializa el consumidor de eventos de placas.
        
        Args:
            bootstrap_servers: Lista de servidores Kafka
            topic: Nombre del topic a consumir
            group_id: ID del grupo de consumidores
        """
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset='earliest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            key_deserializer=lambda x: x.decode('utf-8') if x else None
        )
        
    def process_events(self, handler: Callable[[PlateEvent], None]) -> None:
        """
        Procesa los eventos usando el handler proporcionado.
        
        Args:
            handler: Función que procesa cada evento
        """
        try:
            for message in self.consumer:
                try:
                    # Convertir el mensaje a PlateEvent
                    event_dict = message.value
                    event = PlateEvent(
                        plate_number=event_dict['plate_number'],
                        timestamp=datetime.fromisoformat(event_dict['timestamp']),
                        confidence=event_dict['confidence'],
                        latitude=event_dict['latitude'],
                        longitude=event_dict['longitude'],
                        camera_id=event_dict['camera_id']
                    )
                    
                    # Procesar el evento
                    handler(event)
                    
                except Exception as e:
                    print(f"Error procesando mensaje: {str(e)}")
                    continue
                    
        except KeyboardInterrupt:
            print("Deteniendo el consumidor...")
        finally:
            self.close()
            
    def close(self) -> None:
        """Cierra el consumidor de Kafka"""
        if self.consumer:
            self.consumer.close()
            print("Consumidor cerrado.")