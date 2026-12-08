import os
import shutil

def combine_datasets(source_dirs, output_dir):
    """
    Combina múltiples datasets en un único dataset consolidado.
    :param source_dirs: Lista de directorios fuente a combinar.
    :param output_dir: Directorio donde se guardará el dataset combinado.
    """
    subsets = ["train", "test", "valid"]
    
    for subset in subsets:
        images_output = os.path.join(output_dir, subset, "images")
        labels_output = os.path.join(output_dir, subset, "labels")

        # Crear carpetas de salida si no existen
        os.makedirs(images_output, exist_ok=True)
        os.makedirs(labels_output, exist_ok=True)

        for source_dir in source_dirs:
            images_source = os.path.join(source_dir, subset, "images")
            labels_source = os.path.join(source_dir, subset, "labels")
            
            if os.path.exists(images_source):
                for file in os.listdir(images_source):
                    shutil.copy(os.path.join(images_source, file), images_output)
            
            if os.path.exists(labels_source):
                for file in os.listdir(labels_source):
                    shutil.copy(os.path.join(labels_source, file), labels_output)

if __name__ == "__main__":
    base_path = os.path.dirname(os.path.abspath(__file__))
    data_dir = os.path.join(base_path, "../../data")
    
    source_datasets = [
        os.path.join(
            data_dir,
            "raw/License Plate Recognition.v4-resized640_aug3x-accurate.yolov8"
        ),
        os.path.join(
            data_dir,
            "raw/License Plates.v3-original-license-plates.yolov8.filtered"
        ),
    ]
    output_dataset = os.path.join(
        data_dir,
        "processed/license_plate_dataset"
    )
    
    combine_datasets(source_datasets, output_dataset)
    print(f"Dataset combinado guardado en {output_dataset}")
