import cv2
from typing import Optional

class VideoWriter:
    def __init__(self, path: str, fps: float, width: int, height: int, fourcc: str = "mp4v"):
        self.path = path
        self.fourcc = cv2.VideoWriter_fourcc(*fourcc)
        self.writer = cv2.VideoWriter(path, self.fourcc, fps, (width, height))
        if not self.writer.isOpened():
            raise ValueError(f"No se pudo crear el video de salida: {path}")

    def write(self, frame):
        self.writer.write(frame)

    def release(self):
        self.writer.release()
