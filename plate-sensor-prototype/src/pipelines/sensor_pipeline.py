import os, time, json, logging, statistics, cv2
from typing import Optional
from src.pipelines.vehicle_plate_pipeline import VehicleAndPlatePipeline
from src.ocr.pytesseract_ocr import PlateOCR
from src.services.video_reader import VideoReader
from src.services.video_writer import VideoWriter
from src.services.frame_saver import FrameResultWriter
from src.domain.entities import FrameResult
from src.utils.config import PipelineConfig

logger = logging.getLogger(__name__)

class SensorSimulator:
    def __init__(self, config: PipelineConfig):
        self.config = config
        self.ocr = PlateOCR(mode=config.ocr_mode, strict_pattern=config.strict_plate_pattern) if config.enable_ocr else None
        self.pipeline = VehicleAndPlatePipeline(
            config.vehicle_model_path,
            config.plate_model_path,
            self.ocr,
            resize_input=config.resize_tuple,
            clip_bboxes=config.clip_bboxes,
            ocr_every_n_frames=30,
            ocr_min_area=500
        )
        self.writer = None
        self.result_writer = None
        self.frame_times = []
        self.total_vehicles = 0
        self.total_plates = 0
        self._warmed = False
        self._results_index: dict[int, FrameResult] = {}

    def _log_progress(self, idx: int, result):
        elapsed = sum(self.frame_times)
        fps_est = (idx + 1) / elapsed if elapsed > 0 else 0
        logger.info(json.dumps({
            "event": "progress",
            "frame": idx,
            "vehicles": len(result.vehicles),
            "plates": len(result.plates),
            "fps_est": round(fps_est, 2)
        }, ensure_ascii=False))

    def _final_report(self, processed_frames: int, total_time: float):
        avg_fps = processed_frames / total_time if total_time > 0 else 0
        p95_time = statistics.quantiles(self.frame_times, n=20)[18] if len(self.frame_times) >= 20 else max(self.frame_times, default=0)
        report = {
            "event": "summary",
            "frames": processed_frames,
            "total_time_s": round(total_time, 3),
            "avg_fps": round(avg_fps, 2),
            "avg_frame_time_ms": round(1000 * statistics.mean(self.frame_times), 2) if self.frame_times else 0,
            "p95_frame_time_ms": round(1000 * p95_time, 2),
            "total_vehicles_detected": self.total_vehicles,
            "total_plates_detected": self.total_plates
        }
        logger.info(json.dumps(report, ensure_ascii=False))

    def _warmup(self, frame):
        if self._warmed:
            return
        logger.info("Realizando warmup de modelos (detección inicial sin registrar resultados)...")
        for _ in range(2):
            _ = self.pipeline.detect_vehicles(frame)
        self._warmed = True
        logger.info("Warmup completado")

    def _first_pass(self):
        reader = VideoReader(self.config.video_input)
        first_frame = None
        for _, f in reader:
            first_frame = f
            break
        if first_frame is None:
            logger.error("Video vacío")
            return 0
        self._warmup(first_frame)
        reader.release()
        reader = VideoReader(self.config.video_input)
        out_dir = None
        if self.config.output_data_dir:
            out_dir = os.path.join(self.config.root_dir, self.config.output_data_dir)
            self.result_writer = FrameResultWriter(out_dir, save_frames=self.config.save_frame_images)
        processed = 0
        for idx, frame in reader:
            if self.config.max_frames and processed >= self.config.max_frames:
                break
            if self.config.skip_frames and (idx % (self.config.skip_frames + 1) != 0):
                continue
            t0 = time.time()
            result = self.pipeline.process_frame(idx, frame)
            self.total_vehicles += len(result.vehicles)
            self.total_plates += len(result.plates)
            if self.result_writer:
                # Guardar solo JSON / opcional frames
                self.result_writer.write(frame if self.config.save_frame_images else None, result)
            self._results_index[idx] = result
            frame_time = time.time() - t0
            self.frame_times.append(frame_time)
            processed += 1
            if idx % self.config.print_every == 0:
                self._log_progress(idx, result)
        reader.release()
        return processed

    def _second_pass_video(self):
        if not self.config.output_video:
            return
        reader = VideoReader(self.config.video_input)
        out_path = os.path.join(self.config.root_dir, self.config.output_video)
        self.writer = VideoWriter(out_path, reader.fps, reader.width, reader.height)
        for idx, frame in reader:
            if idx not in self._results_index:
                continue
            result = self._results_index[idx]
            annotated = self.pipeline.draw(frame.copy(), result)
            self.writer.write(annotated)
        reader.release()
        if self.writer:
            self.writer.release()

    def run(self):
        start_time = time.time()
        processed = self._first_pass()
        total_time = time.time() - start_time
        self._final_report(processed, total_time)
        logger.info("Primera pasada completada")
        if self.config.defer_video:
            logger.info("Iniciando segunda pasada para generar video...")
            self._second_pass_video()
            logger.info("Video generado")
        else:
            logger.info("Video ya generado en primera pasada (config.defer_video = False)")
        logger.info("Simulación completada")
