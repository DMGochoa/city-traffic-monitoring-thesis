import os
import logging
import sys
from src.utils.config import PipelineConfig
from src.pipelines.sensor_pipeline import SensorSimulator


def setup_logging():
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s %(levelname)s %(name)s %(message)s',
        handlers=[logging.StreamHandler(sys.stdout)]
    )


def main():
    setup_logging()
    root_dir = os.path.dirname(os.path.abspath(__file__ + '/..'))
    config_path = os.path.join(root_dir, 'configs', 'pipeline.yml')
    cfg = PipelineConfig.load(config_path)
    # Normalizar rutas relativas al root_dir
    cfg.root_dir = root_dir
    # Reemplazar rutas relativas si no son absolutas
    if not os.path.isabs(cfg.video_input):
        cfg.video_input = os.path.join(root_dir, cfg.video_input)
    if cfg.output_video and not os.path.isabs(cfg.output_video):
        cfg.output_video = cfg.output_video  # se concatena dentro del simulador
    if cfg.output_data_dir and not os.path.isabs(cfg.output_data_dir):
        cfg.output_data_dir = cfg.output_data_dir
    logging.info(f"Configuración: defer_video={cfg.defer_video}, strict_plate_pattern={cfg.strict_plate_pattern}")
    simulator = SensorSimulator(cfg)
    simulator.run()


if __name__ == '__main__':
    main()
