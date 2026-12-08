import random
from datetime import datetime
from faker import Faker
from ..models.plate_event import PlateEvent
import time
import threading
from typing import Dict, Optional

fake = Faker()

# Coordenadas aproximadas de Ecuador
ECUADOR_BOUNDS = {
    'min_lat': -4.5,
    'max_lat': 1.5,
    'min_lon': -81.0,
    'max_lon': -75.0
}

class EventGenerator:
    def __init__(self, events_per_second: int = 1):
        self.events_per_second = events_per_second
        self.total_events_generated = 0
        self.start_time = None
        self.is_running = False
        self.lock = threading.Lock()
        self.metrics: Dict[str, int] = {
            'events_generated': 0,
            'events_sent': 0,
            'events_expected': 0
        }
    
    def generate_plate_number(self) -> str:
        """Genera un número de placa en formato ecuatoriano: ABC-1234"""
        letters = ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=3))
        numbers = ''.join(random.choices('0123456789', k=4))
        return f"{letters}-{numbers}"

    def generate_plate_event(self) -> PlateEvent:
        """Genera un evento de detección de placa sintético"""
        with self.lock:
            self.metrics['events_generated'] += 1
            return PlateEvent(
                plate_number=self.generate_plate_number(),
                timestamp=datetime.now(),
                confidence=random.uniform(0.75, 1.0),
                latitude=random.uniform(ECUADOR_BOUNDS['min_lat'], ECUADOR_BOUNDS['max_lat']),
                longitude=random.uniform(ECUADOR_BOUNDS['min_lon'], ECUADOR_BOUNDS['max_lon']),
                camera_id=f"CAM_{random.randint(1, 100):03d}"
            )
    
    def set_rate(self, events_per_second: int):
        """Actualiza la tasa de eventos por segundo"""
        self.events_per_second = events_per_second
    
    def get_metrics(self) -> Dict[str, int]:
        """Retorna las métricas actuales"""
        with self.lock:
            return self.metrics.copy()
    
    def reset_metrics(self):
        """Reinicia las métricas"""
        with self.lock:
            self.metrics = {
                'events_generated': 0,
                'events_sent': 0,
                'events_expected': 0
            }
            self.start_time = time.time()
    
    def update_sent_events(self):
        """Actualiza el contador de eventos enviados"""
        with self.lock:
            self.metrics['events_sent'] += 1
    
    def update_expected_events(self):
        """Actualiza el contador de eventos esperados basado en el tiempo transcurrido"""
        if self.start_time is not None:
            elapsed_time = time.time() - self.start_time
            with self.lock:
                expected = int(elapsed_time * self.events_per_second)
                # Evitar expected < sent que produce éxito >100% y lag negativo
                if expected < self.metrics['events_sent']:
                    expected = self.metrics['events_sent']
                self.metrics['events_expected'] = expected
