import cv2
import numpy as np
from typing import List, Tuple, Dict
from src.detection.yolo_detector import YOLODetector
from src.tracking.deep_sort_tracker import Tracker
from src.ocr.pytesseract_ocr import PlateOCR
from src.domain.entities import Detection, PlateCandidate, FrameResult


class VehicleAndPlatePipeline:
    def __init__(self, vehicle_model_path: str, plate_model_path: str, ocr: PlateOCR | None = None,
                 resize_input: Tuple[int, int] = (640, 640), clip_bboxes: bool = True,
                 ocr_every_n_frames: int = 15, ocr_min_area: int = 250, fallback_loose: bool = True,
                 plate_conf_threshold: float = 0.25):
        self.vehicle_detector = YOLODetector(vehicle_model_path, target_classes=[2, 7])
        # Umbral más laxo para placas
        self.plate_detector = YOLODetector(plate_model_path, target_classes=[0], confidence_threshold=plate_conf_threshold)
        self.tracker = Tracker()
        self.ocr = ocr
        self.resize_input = resize_input
        self.clip_bboxes = clip_bboxes
        self.ocr_every_n_frames = ocr_every_n_frames
        self.ocr_min_area = ocr_min_area
        self.fallback_loose = fallback_loose
        self._ocr_cache: Dict[int, Dict[str, any]] = {}

    @staticmethod
    def scale_bbox_xywh(bbox, source_size, target_size):
        sx = target_size[1] / source_size[1]
        sy = target_size[0] / source_size[0]
        x, y, w, h = bbox
        return [x * sx, y * sy, w * sx, h * sy]

    @staticmethod
    def clip_bbox(bbox, frame_shape):
        x, y, w, h = bbox
        H, W = frame_shape[:2]
        x = max(0, min(x, W - 1))
        y = max(0, min(y, H - 1))
        w = max(1, min(w, W - x))
        h = max(1, min(h, H - y))
        return [x, y, w, h]

    def detect_vehicles(self, frame):
        resized = cv2.resize(frame, self.resize_input)
        detections = self.vehicle_detector.detect(resized)
        tracker_detections = [
            (self.scale_bbox_xywh(b, self.resize_input[::-1], frame.shape[:2]), conf, cid)
            for b, conf, cid in detections
        ]
        if self.clip_bboxes:
            tracker_detections = [ (self.clip_bbox(b, frame.shape), conf, cid) for b, conf, cid in tracker_detections ]
        return tracker_detections

    def detect_plates_in_vehicle(self, vehicle_crop):
        resized = cv2.resize(vehicle_crop, self.resize_input)
        detections = self.plate_detector.detect(resized)
        scaled = [
            (self.scale_bbox_xywh(b, self.resize_input[::-1], vehicle_crop.shape[:2]), conf, cid)
            for b, conf, cid in detections
        ]
        if self.clip_bboxes:
            scaled = [ (self.clip_bbox(b, vehicle_crop.shape), conf, cid) for b, conf, cid in scaled ]
        return scaled

    def _should_ocr(self, track_id: int, frame_index: int, area: float) -> bool:
        if self.ocr is None:
            return False
        entry = self._ocr_cache.get(track_id)
        if entry is None:
            return True  # primera vez
        # si no hay texto en cache reintentar cada 5 frames
        if not entry.get('text') and frame_index - entry['last_frame'] >= 5:
            return True
        if frame_index - entry['last_frame'] >= self.ocr_every_n_frames:
            return True
        # re-ocr si el área cambió significativamente (>30%) indicando acercamiento
        prev_area = entry.get('bbox_area', area)
        if prev_area > 0 and abs(area - prev_area) / prev_area > 0.3:
            return True
        return False

    def _update_cache(self, track_id: int, frame_index: int, text: str | None, conf: float | None, area: float):
        if text:
            prev = self._ocr_cache.get(track_id, {})
            # mantener el mejor si la nueva conf es peor
            if prev and prev.get('conf', 0) > (conf or 0):
                # solo actualizar last_frame/area
                prev['last_frame'] = frame_index
                prev['bbox_area'] = area
                self._ocr_cache[track_id] = prev
                return
            self._ocr_cache[track_id] = {'text': text, 'conf': conf or 0.0, 'last_frame': frame_index, 'bbox_area': area}
        else:
            # incluso sin texto, actualizar last_frame para no reintentar inmediatamente
            prev = self._ocr_cache.get(track_id, {'text': None, 'conf': 0.0})
            prev['last_frame'] = frame_index
            prev['bbox_area'] = area
            self._ocr_cache[track_id] = prev

    def process_frame(self, frame_index: int, frame) -> FrameResult:
        vehicle_detections = self.detect_vehicles(frame)
        tracks = self.tracker.update_tracks(vehicle_detections, frame=frame)

        vehicles: List[Detection] = []
        plates: List[PlateCandidate] = []

        for track in tracks:
            if not track.is_confirmed():
                continue
            l, t, r, b = track.to_ltrb()
            w, h = r - l, b - t
            if self.clip_bboxes:
                l, t, w, h = self.clip_bbox([l, t, w, h], frame.shape)
            vehicles.append(Detection(bbox=(l, t, w, h), confidence=1.0, class_id=0, track_id=track.track_id))

            crop = frame[int(t):int(t+h), int(l):int(l+w)]
            if crop.size == 0:
                continue
            plate_dets = self.detect_plates_in_vehicle(crop)
            for pbbox, conf, cid in plate_dets:
                px, py, pw, ph = pbbox
                area = pw * ph
                global_bbox = (px + l, py + t, pw, ph)
                if self.clip_bboxes:
                    global_bbox = tuple(self.clip_bbox(list(global_bbox), frame.shape))
                text = None
                ocr_conf = None
                pattern_valid = None

                # Solo ejecutar OCR si el área es suficiente; pero SIEMPRE registrar la placa en JSON
                if area >= self.ocr_min_area:
                    if self.ocr and self._should_ocr(track.track_id, frame_index, area):
                        plate_img = crop[int(py):int(py+ph), int(px):int(px+pw)]
                        text, ocr_conf, pattern_valid = self.ocr.read_plate(plate_img)
                        if self.fallback_loose and text is None and getattr(self.ocr, 'strict_pattern', True):
                            self.ocr.strict_pattern = False
                            text, ocr_conf, pattern_valid = self.ocr.read_plate(plate_img)
                            self.ocr.strict_pattern = True
                        self._update_cache(track.track_id, frame_index, text, ocr_conf, area)
                        if text is None:
                            pattern_valid = False
                    else:
                        cached = self._ocr_cache.get(track.track_id)
                        if cached:
                            text = cached.get('text')
                            ocr_conf = cached.get('conf')
                            pattern_valid = True if text else False
                # agregar siempre la placa detectada (aunque sea pequeña y sin OCR)
                plates.append(PlateCandidate(vehicle_track_id=track.track_id, bbox=global_bbox, confidence=conf, text=text, ocr_confidence=ocr_conf, pattern_valid=pattern_valid))

        return FrameResult(frame_index=frame_index, vehicles=vehicles, plates=plates)

    def draw(self, frame, result: FrameResult):
        for v in result.vehicles:
            x, y, w, h = map(int, v.bbox)
            cv2.rectangle(frame, (x, y), (x + w, y + h), (0,255,0), 2)
            cv2.putText(frame, f"ID {v.track_id}", (x, y-5), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (0,255,0), 1)
        for p in result.plates:
            x, y, w, h = map(int, p.bbox)
            cv2.rectangle(frame, (x, y), (x + w, y + h), (255,0,0), 2)
            if p.text:
                label = f"{p.text} ({p.ocr_confidence:.2f})" if p.ocr_confidence is not None else p.text
            else:
                label = f"Plate {p.confidence:.2f}"
            cv2.putText(frame, label, (x, y-5), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (255,0,0), 1)
        return frame
