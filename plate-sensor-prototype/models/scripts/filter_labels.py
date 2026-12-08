import os
import shutil

def filter_labels(input_dir, output_dir, target_class=0):
    """
    Filtra etiquetas de los archivos .txt manteniendo solo la clase target_class.
    :param input_dir: Directorio base con carpetas test, train y valid.
    :param output_dir: Directorio donde se guardará el dataset filtrado.
    :param target_class: Clase objetivo (default: 0 para license plate).
    """
    subsets = ["train", "test", "valid"]
    
    for subset in subsets:
        input_images = os.path.join(input_dir, subset, "images")
        input_labels = os.path.join(input_dir, subset, "labels")
        output_images = os.path.join(output_dir, subset, "images")
        output_labels = os.path.join(output_dir, subset, "labels")

        # Crear carpetas de salida si no existen
        os.makedirs(output_images, exist_ok=True)
        os.makedirs(output_labels, exist_ok=True)

        # Copiar imágenes
        if os.path.exists(input_images):
            for image_file in os.listdir(input_images):
                shutil.copy(os.path.join(input_images, image_file), output_images)

        # Filtrar etiquetas
        if os.path.exists(input_labels):
            for label_file in os.listdir(input_labels):
                if label_file.endswith(".txt"):
                    input_path = os.path.join(input_labels, label_file)
                    output_path = os.path.join(output_labels, label_file)

                    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
                        for line in infile:
                            cls, *coords = line.strip().split()
                            if int(cls) == target_class:
                                outfile.write(f"{cls} {' '.join(coords)}\n")


if __name__ == "__main__":
    base_path = os.path.dirname(os.path.abspath(__file__))
    data_dir = os.path.join(base_path, "../../data/raw")
    
    input_dataset = os.path.join(data_dir, "License Plates.v3-original-license-plates.yolov8")
    output_dataset = os.path.join(data_dir, "License Plates.v3-original-license-plates.yolov8.filtered")
    
    filter_labels(input_dataset, output_dataset)
    print(f"Dataset filtrado guardado en {output_dataset}")
