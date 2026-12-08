import os, json
import cv2
from src.domain.entities import FrameResult
from typing import Optional

class FrameResultWriter:
    def __init__(self, output_dir: str, save_frames: bool = True):
        self.output_dir = output_dir
        self.frames_dir = os.path.join(output_dir, 'frames')
        os.makedirs(self.output_dir, exist_ok=True)
        if save_frames:
            os.makedirs(self.frames_dir, exist_ok=True)
        self.save_frames = save_frames

    def write(self, frame, result: FrameResult):
        if self.save_frames:
            frame_path = os.path.join(self.frames_dir, f"frame_{result.frame_index:08d}.jpg")
            cv2.imwrite(frame_path, frame)
        json_path = os.path.join(self.output_dir, f"frame_{result.frame_index:08d}.json")
        with open(json_path, 'w') as f:
            json.dump(result.to_dict(), f, ensure_ascii=False)
