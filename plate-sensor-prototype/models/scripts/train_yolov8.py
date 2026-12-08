from ultralytics import YOLO
import pandas as pd
import torch
import os


def save_metrics_to_parquet(metrics, losses, output_dir, model_name):
    """
    Guarda las métricas y pérdidas en formato Parquet.
    :param metrics: Diccionario con métricas finales del modelo.
    :param losses: Lista de pérdidas durante el entrenamiento.
    :param output_dir: Directorio donde se guardará el archivo Parquet.
    :param model_name: Nombre del modelo entrenado.
    """
    os.makedirs(output_dir, exist_ok=True)

    # Guardar métricas finales
    metrics_df = pd.DataFrame([metrics])
    metrics_path = os.path.join(output_dir, f"{model_name}_metrics.parquet")
    metrics_df.to_parquet(metrics_path, index=False)

    # Guardar pérdidas
    losses_df = pd.DataFrame(losses, columns=["epoch", "train_loss", "val_loss"])
    losses_path = os.path.join(output_dir, f"{model_name}_losses.parquet")
    losses_df.to_parquet(losses_path, index=False)

    print(f"Métricas guardadas en {metrics_path}")
    print(f"Pérdidas guardadas en {losses_path}")


def train_yolo(model_name, data_yaml, epochs=50, img_size=None, output_dir="data/results", project="models/yolo"):
    """
    Entrena un modelo YOLOv8 y guarda resultados en formato Parquet.
    :param model_name: Nombre del modelo preentrenado (e.g., yolov8n.pt).
    :param data_yaml: Ruta al archivo de configuración del dataset.
    :param epochs: Número de épocas.
    :param img_size: Tamaño de la imagen.
    :param output_dir: Directorio donde se guardarán los resultados.
    """
    model = YOLO(model_name)  # Cargar modelo preentrenado
    results = model.train(
        data=data_yaml,
        epochs=epochs,
        project=project,
        name="license_plate_detector",
        save=True,
        device=("cuda" if torch.cuda.is_available() else "cpu"),
    )

    # Extraer métricas finales
    metrics = {
        "mAP_50": results.metrics["map50"],          # Mean Average Precision @ IoU=50%
        "mAP_50_95": results.metrics["map"],         # Mean Average Precision @ IoU=50:95
        "IoU": results.metrics.get("iou", None),     # IoU si está disponible
        "precision": results.metrics["precision"],   # Precisión global
        "recall": results.metrics["recall"],         # Recall global
        "F1": results.metrics.get("f1", None),       # F1-Score si está disponible
        "AP": results.metrics.get("ap", None),       # Average Precision si está disponible
    }

    # Extraer pérdidas por época
    losses = [
        {"epoch": i, "train_loss": train_loss, "val_loss": val_loss}
        for i, (train_loss, val_loss) in enumerate(
            zip(results.losses["train"], results.losses["val"])
        )
    ]

    # Guardar métricas y pérdidas en formato Parquet
    save_metrics_to_parquet(metrics, losses, output_dir, model_name.split(".")[0])


if __name__ == "__main__":
    root_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    models_dir = os.path.join(root_dir, "models")
    data_dir = os.path.join(root_dir, "data")
    
    train_yolo(
        model_name=os.path.join(models_dir, "yolo/yolov8n.pt"), 
        data_yaml=os.path.join(models_dir, "yolo/license_plate.yaml"),
        epochs=100,
        #img_size=640,
        output_dir=os.path.join(data_dir, "results"),
        project=os.path.join(models_dir, "yolo"),
    )
