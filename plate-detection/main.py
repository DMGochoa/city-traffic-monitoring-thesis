# The dataset is from https://universe.roboflow.com/roboflow-universe-projects/license-plate-recognition-rxg4e/dataset/4

# Fine-tune yolov8m (pretrained on COCO) for license plate detection.
from ultralytics import YOLO
import json
import os
import gc
import torch

# --- Checkpoint / resume config ---
SAVE_PERIOD = 10   # Save a named checkpoint every N epochs (e.g. epoch10.pt, epoch20.pt...)
run_dir     = os.path.join('runs', 'detect', 'plate_train')
last_ckpt   = os.path.join(run_dir, 'weights', 'last.pt')
resume_training = os.path.exists(last_ckpt)


def on_model_save(trainer):
    """
    Called immediately after writing a checkpoint to disk (last.pt, best.pt, or epochN.pt).
    Flushes GPU cache and Python garbage right after the write so the allocations
    used by the serialization don't linger in memory during the next epoch.
    """
    torch.cuda.empty_cache()
    gc.collect()


if __name__ == '__main__':
    config_path = os.path.join(
        os.getcwd(),
        'plate-detection',
        'config',
        'config_plate.yaml')

    if resume_training:
        print(f"Resuming from checkpoint: {last_ckpt}")
        model = YOLO(last_ckpt)
    else:
        print("Starting training from pretrained COCO weights (transfer learning).")
        model = YOLO('yolov8m.pt')  # Pretrained on COCO — converges faster than from scratch

    # Register memory-cleanup callback
    model.add_callback('on_model_save', on_model_save)

    results = model.train(
        data=config_path,
        epochs=100,
        patience=25,             # Early stopping if no improvement for 25 epochs
        device=0,
        project='runs',
        name='plate_train',
        exist_ok=True,
        resume=resume_training,
        save=True,               # Save last.pt and best.pt (after every epoch)
        save_period=SAVE_PERIOD, # Also save epochN.pt every 10 epochs as backup
        batch=24,
        amp=True,                # Mixed precision (default, made explicit for clarity)
        cache='disk',            # Cache decoded images on disk to skip re-decoding each epoch
    )

    # --- Final evaluation ---
    def save_metrics(metrics, save_dir, split_name):
        summary = {
            'split': split_name,
            'metrics/precision(B)': metrics.results_dict.get('metrics/precision(B)'),
            'metrics/recall(B)': metrics.results_dict.get('metrics/recall(B)'),
            'metrics/mAP50(B)': metrics.results_dict.get('metrics/mAP50(B)'),
            'metrics/mAP50-95(B)': metrics.results_dict.get('metrics/mAP50-95(B)'),
            'fitness': metrics.results_dict.get('fitness'),
            'speed': {
                'preprocess_ms': metrics.speed.get('preprocess'),
                'inference_ms': metrics.speed.get('inference'),
                'postprocess_ms': metrics.speed.get('postprocess'),
            }
        }
        path = os.path.join(save_dir, 'metrics_summary.json')
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(summary, f, indent=2)
        print(f"Metrics saved to {path}")

    # Evaluate on validation split (used during training for model selection)
    metrics_val = model.val(
        data=config_path,
        split='val',
        device=0,
        save_json=True,
        project='runs',
        name='plate_eval_val'
    )

    # Evaluate on test split (held-out, unbiased final evaluation)
    metrics_test = model.val(
        data=config_path,
        split='test',
        device=0,
        save_json=True,
        project='runs',
        name='plate_eval_test'
    )

    save_metrics(metrics_val, metrics_val.save_dir, 'val')
    save_metrics(metrics_test, metrics_test.save_dir, 'test')
