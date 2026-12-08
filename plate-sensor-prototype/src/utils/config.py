from dataclasses import dataclass
import os
import yaml
from typing import Any, Dict

@dataclass
class ModelConfig:
    root_dir: str
    vehicle_model: str = "models/yolo/yolov8l.pt"
    plate_model: str = "models/yolo/license_plate_detector2/weights/best.pt"

    def vehicle_model_path(self) -> str:
        return os.path.join(self.root_dir, self.vehicle_model)

    def plate_model_path(self) -> str:
        return os.path.join(self.root_dir, self.plate_model)

@dataclass
class PipelineConfig:
    root_dir: str
    video_input: str
    output_video: str | None
    output_data_dir: str | None
    vehicle_model: str
    plate_model: str
    enable_ocr: bool = False
    ocr_mode: str = "basic"  # basic|segmented|auto
    skip_frames: int = 0
    resize_width: int = 640
    resize_height: int = 640
    print_every: int = 50
    clip_bboxes: bool = True
    max_frames: int | None = None
    defer_video: bool = False              # nuevo: generar video en segunda pasada
    save_frame_images: bool = False        # guardar frames anotados en primera pasada
    strict_plate_pattern: bool = True      # forzar patrón AAA999

    @property
    def vehicle_model_path(self):
        return os.path.join(self.root_dir, self.vehicle_model)

    @property
    def plate_model_path(self):
        return os.path.join(self.root_dir, self.plate_model)

    @property
    def resize_tuple(self):
        return (self.resize_width, self.resize_height)

    @staticmethod
    def load(path: str) -> 'PipelineConfig':
        with open(path, 'r') as f:
            data: Dict[str, Any] = yaml.safe_load(f)
        root_dir = data.get('root_dir', '.')
        return PipelineConfig(
            root_dir=root_dir,
            video_input=data['video_input'],
            output_video=data.get('output_video'),
            output_data_dir=data.get('output_data_dir'),
            vehicle_model=data['vehicle_model'],
            plate_model=data['plate_model'],
            enable_ocr=data.get('enable_ocr', False),
            ocr_mode=data.get('ocr_mode', 'basic'),
            skip_frames=int(data.get('skip_frames', 0)),
            resize_width=int(data.get('resize_width', 640)),
            resize_height=int(data.get('resize_height', 640)),
            print_every=int(data.get('print_every', 50)),
            clip_bboxes=bool(data.get('clip_bboxes', True)),
            max_frames=data.get('max_frames'),
            defer_video=bool(data.get('defer_video', False)),
            save_frame_images=bool(data.get('save_frame_images', False)),
            strict_plate_pattern=bool(data.get('strict_plate_pattern', True))
        )
