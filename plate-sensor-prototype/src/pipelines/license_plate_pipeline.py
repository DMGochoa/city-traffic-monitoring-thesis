import cv2
import numpy as np
from src.detection.yolo_detector import YOLODetector
from src.tracking.deep_sort_tracker import Tracker

class LicensePlatePipeline:
    def __init__(self, vehicle_model_path: str, plate_model_path: str):
        """
        Pipeline para detección de vehículos, placas y seguimiento.
        :param vehicle_model_path: Ruta al modelo YOLO para detección de vehículos.
        :param plate_model_path: Ruta al modelo YOLO para detección de placas.
        """
        self.vehicle_detector = YOLODetector(vehicle_model_path, target_classes=[2, 7])  # Clase 1 = vehículo
        self.plate_detector = YOLODetector(plate_model_path, target_classes=[0])  # Clase 0 = placa
        self.tracker = Tracker()

    @staticmethod
    def scale_coordinates(bbox, original_size, resized_size):
        """
        Escala las coordenadas de un bounding box al tamaño original.
        :param bbox: Bounding box [x, y, width, height].
        :param original_size: Tamaño original de la imagen (alto, ancho).
        :param resized_size: Tamaño redimensionado de la imagen (alto, ancho).
        :return: Bounding box escalado en formato [x1, y1, x2, y2].
        """
        scale_x = original_size[1] / resized_size[1]
        scale_y = original_size[0] / resized_size[0]
        x, y, w, h = bbox
        x1 = x * scale_x
        y1 = y * scale_y
        x2 = (x + w) * scale_x
        y2 = (y + h) * scale_y
        print(f"Original bbox: {[x, y, x + w, y + h]}, Scaled bbox: {[x1, y1, x2, y2]}")
        return [x1, y1, x2, y2]


    def process_frame(self, frame: np.ndarray):
        """
        Procesa un frame, detecta vehículos y placas, y realiza seguimiento.
        :param frame: Frame de entrada.
        :return: Detecciones de vehículos y placas.
        """
        original_size = frame.shape[:2]  # (alto, ancho)
        resized_frame = cv2.resize(frame, (640, 640))
        resized_size = resized_frame.shape[:2]
        print(f"Original size: {original_size}, Resized size: {resized_size}")
        # Detección de vehículos
        vehicle_detections = self.vehicle_detector.detect(resized_frame)
        print(f"Number of detections: {len(vehicle_detections)}")
        # Escalar coordenadas al tamaño original
        scaled_vehicle_detections = []
        for bbox, confidence, class_id in vehicle_detections:
            scaled_bbox = self.scale_coordinates(bbox, original_size, resized_size)
            scaled_vehicle_detections.append((scaled_bbox, confidence, class_id))

        # Preparar detecciones para el tracker
        tracker_detections = [
            ([bbox[0], bbox[1], bbox[2], bbox[3]], confidence, class_id)
            for bbox, confidence, class_id in scaled_vehicle_detections
        ]
        print(f"Tracker detections: {tracker_detections}")

        # Actualizar el tracker
        tracks = self.tracker.update_tracks(tracker_detections, frame=frame)
        print(tracks)
        # Recortes de vehículos y detección de placas
        plate_detections = []
        for track in tracks:
            if not track.is_confirmed():
                continue

            ltrb = track.to_ltrb()  # Bounding box del tracker [left, top, right, bottom]
            x1, y1, x2, y2 = map(int, ltrb)
            vehicle_crop = frame[y1:y2, x1:x2]

            if vehicle_crop.size > 0:  # Verificar que el recorte no esté vacío
                resized_crop = cv2.resize(vehicle_crop, (640, 640))
                crop_plate_detections = self.plate_detector.detect(resized_crop)

                # Escalar coordenadas de placas al tamaño original
                for bbox, confidence, class_id in crop_plate_detections:
                    scaled_bbox = self.scale_coordinates(bbox, vehicle_crop.shape[:2], resized_crop.shape[:2])
                    plate_detections.append((scaled_bbox, confidence, class_id))

        return tracks, plate_detections

