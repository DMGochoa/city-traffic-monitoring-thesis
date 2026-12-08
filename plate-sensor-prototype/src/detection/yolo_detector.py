from ultralytics import YOLO
import torch
import numpy as np

class YOLODetector:
    def __init__(self, model_path: str, target_classes: list[int] = None, confidence_threshold: float = 0.5):
        """
        :param model_path: Ruta al modelo YOLO
        :param target_classes: Lista de índices de clases objetivo (por ejemplo, [2] para carros)
        :param confidence_threshold: Puntaje mínimo de confianza para aceptar detecciones
        """
        self.model = YOLO(model_path)
        self.model = self.model.to("cuda" if torch.cuda.is_available() else "cpu")
        self.target_classes = target_classes
        self.confidence_threshold = confidence_threshold

    def detect(self, frame: np.ndarray):
        # verbose False para evitar I/O pesado por frame
        results = self.model.predict(source=frame, verbose=False)
        detections = []
        for result in results:
            for box in result.boxes:
                confidence = float(box.conf[0].cpu().numpy())
                if confidence < self.confidence_threshold:
                    continue
                class_id = int(box.cls[0].cpu().numpy())
                if self.target_classes is None or class_id in self.target_classes:
                    x1, y1, x2, y2 = box.xyxy[0].cpu().numpy()
                    width = float(x2 - x1)
                    height = float(y2 - y1)
                    detections.append(([float(x1), float(y1), width, height], confidence, class_id))
        return detections


