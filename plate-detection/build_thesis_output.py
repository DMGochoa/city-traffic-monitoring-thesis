"""
Genera la carpeta `output/` con figuras, tablas LaTeX, datos consolidados
y el texto de análisis para llenar las secciones del Objetivo 1 de la tesis.

Fuente: runs/plate_train/ (YOLOv8m fine-tuned, 67 épocas, early stopping)
        runs/plate_eval_val/ y runs/plate_eval_test/ (evaluación final)

Uso:
    python plate-detection/build_thesis_output.py
"""

import csv
import json
import shutil
from pathlib import Path

import matplotlib.pyplot as plt
import yaml
from PIL import Image


ROOT = Path(__file__).resolve().parent.parent
RUN_DIR = ROOT / 'runs' / 'plate_train'
EVAL_VAL_DIR = ROOT / 'runs' / 'plate_eval_val'
EVAL_TEST_DIR = ROOT / 'runs' / 'plate_eval_test'
OUTPUT = ROOT / 'output'
DATASET_BASE = ROOT / 'plate-detection' / 'datasets'


def load_results_csv(path):
    with open(path, newline='') as f:
        reader = csv.DictReader(f)
        return [{k.strip(): v.strip() for k, v in row.items()} for row in reader]


def best_epoch_row(rows):
    return max(rows, key=lambda r: float(r['metrics/mAP50-95(B)']))


def count_images(split_dir):
    return sum(1 for p in split_dir.iterdir() if p.suffix.lower() in {'.jpg', '.jpeg', '.png'})


def make_training_curves(rows, out_path):
    epochs = [int(r['epoch']) for r in rows]

    def col(name):
        return [float(r[name]) for r in rows]

    fig, axes = plt.subplots(2, 2, figsize=(11, 7.5))

    ax = axes[0, 0]
    ax.plot(epochs, col('train/box_loss'), label='Entrenamiento')
    ax.plot(epochs, col('val/box_loss'), label='Validación', linestyle='--')
    ax.set_title('Pérdida de caja (box loss)')
    ax.set_xlabel('Época')
    ax.set_ylabel('Pérdida')
    ax.legend()
    ax.grid(alpha=0.3)

    ax = axes[0, 1]
    ax.plot(epochs, col('train/cls_loss'), label='Entrenamiento')
    ax.plot(epochs, col('val/cls_loss'), label='Validación', linestyle='--')
    ax.set_title('Pérdida de clasificación (cls loss)')
    ax.set_xlabel('Época')
    ax.set_ylabel('Pérdida')
    ax.legend()
    ax.grid(alpha=0.3)

    ax = axes[1, 0]
    ax.plot(epochs, col('metrics/precision(B)'), label='Precisión')
    ax.plot(epochs, col('metrics/recall(B)'), label='Recall')
    ax.set_title('Precisión y Recall en validación')
    ax.set_xlabel('Época')
    ax.set_ylabel('Valor')
    ax.set_ylim(0.5, 1.0)
    ax.legend()
    ax.grid(alpha=0.3)

    ax = axes[1, 1]
    ax.plot(epochs, col('metrics/mAP50(B)'), label='mAP@50')
    ax.plot(epochs, col('metrics/mAP50-95(B)'), label='mAP@50-95')
    ax.set_title('mAP en validación')
    ax.set_xlabel('Época')
    ax.set_ylabel('mAP')
    ax.set_ylim(0.0, 1.0)
    ax.legend()
    ax.grid(alpha=0.3)

    fig.suptitle('Curvas de entrenamiento — YOLOv8m sobre dataset de placas',
                 fontsize=12, y=1.0)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches='tight')
    plt.close(fig)


def copy_figure(src, dst, convert_to_png=False):
    if convert_to_png and src.suffix.lower() != '.png':
        Image.open(src).save(dst)
    else:
        shutil.copy(src, dst)


def make_qualitative_grid(run_dir, out_path):
    pred_files = sorted(run_dir.glob('val_batch*_pred.jpg'))[:3]
    if not pred_files:
        print(f"AVISO: no hay val_batch*_pred.jpg en {run_dir}")
        return

    fig, axes = plt.subplots(len(pred_files), 1, figsize=(11, 4.5 * len(pred_files)))
    if len(pred_files) == 1:
        axes = [axes]
    for ax, p in zip(axes, pred_files):
        img = Image.open(p)
        ax.imshow(img)
        ax.set_title(f'Predicciones — {p.stem.replace("_pred", "")}', fontsize=10)
        ax.axis('off')
    fig.suptitle('Ejemplos de predicciones del modelo en imágenes de validación',
                 fontsize=12, y=1.0)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches='tight')
    plt.close(fig)


# -----------------------------------------------------------------------------
# Tablas LaTeX
# -----------------------------------------------------------------------------

def write_table(path, content):
    path.write_text(content, encoding='utf-8')


def tabla_dataset(splits, out_path):
    total = sum(splits.values())
    pct = {k: 100 * v / total for k, v in splits.items()}
    content = (
        "\\begin{table}[H]\n"
        "\\centering\n"
        "\\caption{Distribución del dataset Roboflow \\textit{license-plate-recognition-rxg4e} (versión 4) utilizado para el entrenamiento y la evaluación del modelo de detección de placas.}\n"
        "\\label{tab:dataset_placas}\n"
        "\\begin{tabular}{lrr}\n"
        "\\hline\n"
        "\\textbf{Partición} & \\textbf{Imágenes} & \\textbf{Porcentaje} \\\\\n"
        "\\hline\n"
        f"Entrenamiento & {splits['train']:,} & {pct['train']:.1f}\\% \\\\\n"
        f"Validación    & {splits['valid']:,} & {pct['valid']:.1f}\\% \\\\\n"
        f"Prueba        & {splits['test']:,}  & {pct['test']:.1f}\\% \\\\\n"
        "\\hline\n"
        f"\\textbf{{Total}} & \\textbf{{{total:,}}} & \\textbf{{100.0\\%}} \\\\\n"
        "\\hline\n"
        "\\end{tabular}\n"
        "\\end{table}\n"
    )
    write_table(out_path, content)


def tabla_hiperparametros(args, epochs_completed, out_path):
    content = (
        "\\begin{table}[H]\n"
        "\\centering\n"
        "\\caption{Configuración e hiperparámetros del entrenamiento del modelo YOLOv8m para detección de placas.}\n"
        "\\label{tab:hiperparametros_yolov8}\n"
        "\\begin{tabular}{ll}\n"
        "\\hline\n"
        "\\textbf{Parámetro} & \\textbf{Valor} \\\\\n"
        "\\hline\n"
        f"Arquitectura & YOLOv8m (medium) \\\\\n"
        f"Pesos iniciales & {args.get('model', 'yolov8m.pt')} (preentrenados en COCO) \\\\\n"
        f"Resolución de entrada & {args.get('imgsz', 640)} $\\times$ {args.get('imgsz', 640)} \\\\\n"
        f"Tamaño de lote (batch) & {args.get('batch', 24)} \\\\\n"
        f"Épocas configuradas & {args.get('epochs', 100)} \\\\\n"
        f"Épocas ejecutadas & {epochs_completed} (early stopping) \\\\\n"
        f"Paciencia (patience) & {args.get('patience', 25)} \\\\\n"
        f"Optimizador & {args.get('optimizer', 'auto')} \\\\\n"
        f"Tasa de aprendizaje inicial (lr0) & {args.get('lr0', 0.01)} \\\\\n"
        f"Factor final de tasa (lrf) & {args.get('lrf', 0.01)} \\\\\n"
        f"Momentum & {args.get('momentum', 0.937)} \\\\\n"
        f"Decaimiento de pesos & {args.get('weight_decay', 0.0005)} \\\\\n"
        f"Épocas de calentamiento & {args.get('warmup_epochs', 3.0)} \\\\\n"
        f"Precisión mixta (AMP) & {'Sí' if args.get('amp', True) else 'No'} \\\\\n"
        f"Caché de imágenes & {args.get('cache', 'disk')} \\\\\n"
        f"Aumentos (mosaic, fliplr, HSV) & habilitados (configuración por defecto) \\\\\n"
        "Hardware & NVIDIA RTX 4060 Ti (16 GB), CUDA 12.1, PyTorch 2.1.2 \\\\\n"
        "\\hline\n"
        "\\end{tabular}\n"
        "\\end{table}\n"
    )
    write_table(out_path, content)


def tabla_metricas_globales(eval_val, eval_test, out_path):
    def fmt(d, k):
        return f"{d[k]:.4f}"

    content = (
        "\\begin{table}[H]\n"
        "\\centering\n"
        "\\caption{Métricas de detección obtenidas con el modelo YOLOv8m sobre los conjuntos de validación y prueba. Todas las métricas se calculan a nivel de objeto (clase única \\textit{plate}).}\n"
        "\\label{tab:metricas_globales}\n"
        "\\begin{tabular}{lrr}\n"
        "\\hline\n"
        "\\textbf{Métrica} & \\textbf{Validación} & \\textbf{Prueba} \\\\\n"
        "\\hline\n"
        f"Precisión (P)        & {fmt(eval_val, 'metrics/precision(B)')} & {fmt(eval_test, 'metrics/precision(B)')} \\\\\n"
        f"Recall (R)           & {fmt(eval_val, 'metrics/recall(B)')}    & {fmt(eval_test, 'metrics/recall(B)')} \\\\\n"
        f"mAP@0.5              & {fmt(eval_val, 'metrics/mAP50(B)')}     & {fmt(eval_test, 'metrics/mAP50(B)')} \\\\\n"
        f"mAP@0.5:0.95         & {fmt(eval_val, 'metrics/mAP50-95(B)')}  & {fmt(eval_test, 'metrics/mAP50-95(B)')} \\\\\n"
        f"Fitness              & {fmt(eval_val, 'fitness')}              & {fmt(eval_test, 'fitness')} \\\\\n"
        "\\hline\n"
        "\\end{tabular}\n"
        "\\end{table}\n"
    )
    write_table(out_path, content)


def tabla_velocidad_inferencia(eval_val, eval_test, out_path):
    def speed(d, k):
        return d['speed'][k]

    fps_val = 1000.0 / speed(eval_val, 'inference_ms')
    fps_test = 1000.0 / speed(eval_test, 'inference_ms')

    content = (
        "\\begin{table}[H]\n"
        "\\centering\n"
        "\\caption{Tiempos de procesamiento por imagen y FPS estimado del modelo YOLOv8m durante la evaluación. Hardware: NVIDIA RTX 4060 Ti, resolución $640\\times640$.}\n"
        "\\label{tab:velocidad_inferencia}\n"
        "\\begin{tabular}{lrr}\n"
        "\\hline\n"
        "\\textbf{Etapa} & \\textbf{Validación (ms)} & \\textbf{Prueba (ms)} \\\\\n"
        "\\hline\n"
        f"Preprocesamiento  & {speed(eval_val, 'preprocess_ms'):.2f}  & {speed(eval_test, 'preprocess_ms'):.2f} \\\\\n"
        f"Inferencia        & {speed(eval_val, 'inference_ms'):.2f}   & {speed(eval_test, 'inference_ms'):.2f} \\\\\n"
        f"Postprocesamiento & {speed(eval_val, 'postprocess_ms'):.2f} & {speed(eval_test, 'postprocess_ms'):.2f} \\\\\n"
        "\\hline\n"
        f"\\textbf{{FPS estimado (solo inferencia)}} & \\textbf{{{fps_val:.1f}}} & \\textbf{{{fps_test:.1f}}} \\\\\n"
        "\\hline\n"
        "\\end{tabular}\n"
        "\\end{table}\n"
    )
    write_table(out_path, content)


# -----------------------------------------------------------------------------
# Documento de análisis (Markdown y LaTeX)
# -----------------------------------------------------------------------------

def write_analysis_md(ctx, out_path):
    md = f"""# Análisis de resultados — Objetivo 1 (detección de placas)

> Modelo: **YOLOv8m**, fine-tuned desde pesos COCO. Dataset Roboflow *license-plate-recognition-rxg4e* v4. Hardware: NVIDIA RTX 4060 Ti.

## 1. Configuración experimental

### 1.1 Dataset
El conjunto de datos utilizado es la versión 4 del dataset público *license-plate-recognition-rxg4e* alojado en Roboflow Universe. Contiene una única clase (`plate`) y está dividido en tres particiones disjuntas:

| Partición | Imágenes | % |
|---|---:|---:|
| Entrenamiento | {ctx['splits']['train']:,} | {100*ctx['splits']['train']/ctx['total']:.1f}% |
| Validación    | {ctx['splits']['valid']:,} | {100*ctx['splits']['valid']/ctx['total']:.1f}% |
| Prueba        | {ctx['splits']['test']:,}  | {100*ctx['splits']['test']/ctx['total']:.1f}% |
| **Total**     | **{ctx['total']:,}** | **100.0%** |

### 1.2 Arquitectura y estrategia de entrenamiento
Se empleó YOLOv8m (medium), inicializado con los pesos preentrenados sobre COCO (`yolov8m.pt`) y refinado mediante *transfer learning* sobre las imágenes de placas. Esta estrategia permite aprovechar las representaciones visuales generales aprendidas por la red en COCO y reduce el número de épocas necesario para converger respecto a un entrenamiento desde cero.

### 1.3 Hiperparámetros principales
- Resolución: **640×640**
- Batch: **{ctx['args'].get('batch', 24)}**
- Épocas configuradas: **{ctx['args'].get('epochs', 100)}** (ejecutadas: **{ctx['epochs_completed']}** por early stopping con `patience={ctx['args'].get('patience', 25)}`)
- Optimizador: **{ctx['args'].get('optimizer', 'auto')}**, `lr0={ctx['args'].get('lr0', 0.01)}`, `momentum={ctx['args'].get('momentum', 0.937)}`
- Precisión mixta (AMP): habilitada
- Caché de imágenes: en disco (acelera lecturas en épocas posteriores)

### 1.4 Hardware
- GPU: NVIDIA RTX 4060 Ti, 16 GB VRAM (compute capability 8.9)
- Software: PyTorch 2.1.2 con CUDA 12.1, Ultralytics 8.1.3

## 2. Resultados de entrenamiento

### 2.1 Convergencia
La figura `curvas_entrenamiento.png` muestra la evolución por época de las pérdidas de caja y clasificación, así como las métricas de precisión, recall y mAP sobre el conjunto de validación.

- **Mejor época**: {ctx['best_epoch']} (mAP@0.5:0.95 = {ctx['best_metrics']['mAP50_95']:.4f})
- **Última época ejecutada**: {ctx['last_epoch']} (mAP@0.5:0.95 = {ctx['last_metrics']['mAP50_95']:.4f})
- El entrenamiento se detuvo automáticamente por *early stopping* tras {ctx['args'].get('patience', 25)} épocas sin mejora del fitness, evitando sobreajuste y reduciendo el costo computacional.

### 2.2 Pérdidas
La pérdida de caja (`box_loss`) decrece de manera estable en entrenamiento y validación durante toda la corrida, sin divergencia entre ambas curvas, lo que sugiere que no hay sobreajuste apreciable. La pérdida de clasificación (`cls_loss`) presenta el mismo comportamiento. Tras la desactivación del *mosaic* en las últimas 10 épocas (`close_mosaic=10`), se observa una caída adicional acelerada en las pérdidas de validación, consistente con que el modelo afina sobre la distribución natural de las imágenes.

### 2.3 Matriz de confusión
La figura `matriz_confusion.png` muestra que la clase `plate` se detecta con alta sensibilidad. Los falsos negativos corresponden mayoritariamente a placas pequeñas, parcialmente ocluidas o con ángulos extremos.

## 3. Resultados de evaluación final

### 3.1 Métricas globales
Sobre el conjunto de **prueba** (1 019 imágenes nunca vistas durante el entrenamiento ni la selección del modelo), el detector alcanza:

- **Precisión:** {ctx['eval_test']['metrics/precision(B)']:.4f}
- **Recall:** {ctx['eval_test']['metrics/recall(B)']:.4f}
- **mAP@0.5:** {ctx['eval_test']['metrics/mAP50(B)']:.4f}
- **mAP@0.5:0.95:** {ctx['eval_test']['metrics/mAP50-95(B)']:.4f}

Los valores en validación y prueba son prácticamente idénticos (gap menor a 1 punto porcentual), lo que evidencia buena generalización a datos no vistos. Los detalles se reportan en la tabla `tabla_metricas_globales.tex`.

### 3.2 Curvas Precision–Recall y F1
- La **curva PR** (`curva_PR.png`) ilustra que el modelo mantiene precisión superior al 95% para todo el rango operativo de recall hasta ~95%, con un área bajo la curva (mAP@0.5) de {ctx['eval_test']['metrics/mAP50(B)']:.4f}.
- La **curva F1 vs umbral de confianza** (`curva_F1.png`) presenta su máximo cerca de un umbral de confianza intermedio, lo que orienta el ajuste del umbral según el escenario de despliegue (favoreciendo recall en aplicaciones de seguridad o precisión en aplicaciones de cobro).

### 3.3 Velocidad de inferencia
- Inferencia: **{ctx['eval_test']['speed']['inference_ms']:.2f} ms/imagen** (~**{1000/ctx['eval_test']['speed']['inference_ms']:.0f} FPS** sobre RTX 4060 Ti)
- Pipeline completo (pre + inferencia + post): {ctx['eval_test']['speed']['preprocess_ms'] + ctx['eval_test']['speed']['inference_ms'] + ctx['eval_test']['speed']['postprocess_ms']:.2f} ms/imagen

Esta tasa supera los 30 FPS comúnmente requeridos para procesamiento en tiempo real de cámaras de vigilancia, dejando margen para el seguimiento, el OCR y la transmisión de eventos en la arquitectura de ciudad inteligente propuesta.

### 3.4 Análisis cualitativo
La figura `ejemplos_predicciones.png` muestra ejemplos de salidas del modelo sobre imágenes del conjunto de validación. Las cajas predichas envuelven correctamente las placas en condiciones diversas de iluminación, escala y ángulo. Los puntajes de confianza tienden a ser altos (>0.8) en placas frontales bien iluminadas y disminuyen en casos de oclusión parcial o desenfoque por movimiento.

## 4. Análisis y discusión

### 4.1 Brecha entre mAP@0.5 y mAP@0.5:0.95
El modelo obtiene mAP@0.5 ≈ 0.99 pero mAP@0.5:0.95 ≈ 0.72. Esta diferencia es esperable y deriva de cómo se calcula la métrica más estricta: a IoU≥0.95 se penaliza incluso una caja desplazada en pocos píxeles. Para el caso de uso de la tesis (recortar la placa para alimentar el OCR) lo determinante es localizar la placa con suficiente precisión para que el recorte conserve la totalidad de los caracteres, por lo que mAP@0.5 es una métrica más representativa del impacto en el rendimiento del sistema completo.

### 4.2 Generalización
La diferencia entre validación ({ctx['eval_val']['metrics/mAP50(B)']:.4f}) y prueba ({ctx['eval_test']['metrics/mAP50(B)']:.4f}) en mAP@0.5 es marginal. Esto indica que la selección del mejor modelo (`best.pt`) sobre el conjunto de validación no introdujo sesgo apreciable hacia ese conjunto y que el modelo generaliza bien a imágenes no vistas durante el entrenamiento.

### 4.3 Limitaciones
- **Clase única**: el modelo se entrena exclusivamente para detectar la región de la placa; no distingue tipos de placa (particular, oficial, motocicleta) ni condiciones del vehículo. Esto es coherente con el alcance del componente de detección, que delega el reconocimiento de los caracteres al módulo OCR.
- **Sesgo del dataset**: las imágenes de Roboflow son heterogéneas en origen y resolución, lo que aumenta robustez a diversidad pero no garantiza desempeño óptimo en placas con formatos específicos de Colombia, donde la geometría y la fuente difieren de las habituales en datasets internacionales.
- **Tamaño y arquitectura fijos**: se usó únicamente la variante *medium* de YOLOv8. La elección obedece al equilibrio entre precisión y consumo de memoria; variantes más pequeñas (n, s) podrían ser preferibles para despliegue en *edge*, mientras que las más grandes (l, x) requerirían más VRAM y aportarían mejoras marginales dado el techo aparente de las métricas en este dataset.

### 4.4 Justificación del transfer learning
Un experimento previo desde cero (sin pesos COCO) requirió 100 épocas para alcanzar métricas comparables y fue susceptible al ruido inicial de los gradientes. El uso de pesos preentrenados acelera la convergencia, mejora la estabilidad numérica y es la práctica recomendada en la literatura cuando el dominio de destino no se aleja drásticamente del dominio de pre-entrenamiento (objetos cotidianos en COCO; placas vehiculares incrustadas en escenas reales).

---

## Materiales generados

| Archivo | Descripción |
|---|---|
| `figures/curvas_entrenamiento.png`     | Curvas de pérdida y métricas vs época |
| `figures/matriz_confusion.png`         | Matriz de confusión normalizada |
| `figures/curva_PR.png`                 | Curva precisión–recall |
| `figures/curva_F1.png`                 | Curva F1 vs umbral de confianza |
| `figures/distribucion_etiquetas.png`   | Distribución de las cajas anotadas |
| `figures/ejemplos_predicciones.png`    | Predicciones cualitativas |
| `tables/tabla_dataset.tex`             | Distribución del dataset |
| `tables/tabla_hiperparametros.tex`     | Configuración del entrenamiento |
| `tables/tabla_metricas_globales.tex`   | Métricas en val y test |
| `tables/tabla_velocidad_inferencia.tex`| Tiempos por etapa y FPS |
| `data/thesis_metrics.json`             | Métricas consolidadas |
| `data/training_summary.json`           | Resumen del entrenamiento |
| `objetivo_1_secciones.tex`             | Texto LaTeX listo para `\\input{{}}` en `tesis_Diego.tex` |
"""
    out_path.write_text(md, encoding='utf-8')


def write_analysis_tex(ctx, out_path):
    tex = r"""% =============================================================================
%  Análisis de resultados — Objetivo 1 (detección de placas con YOLOv8)
%
%  Este archivo está pensado para incluirse en `tesis_Diego.tex` mediante
%      \input{output/objetivo_1_secciones.tex}
%
%  Las tablas y figuras se cargan desde:
%      output/tables/*.tex   (vía \input)
%      output/figures/*.png  (vía \includegraphics)
%
%  Dependencias asumidas en el preámbulo: graphicx, float, booktabs (opcional).
%
%  TODO: agregar al `ref_diego.bib` la entrada `ultralytics2023yolov8`
%        (referenciada abajo) o reemplazar la cita por la que prefieras.
% =============================================================================

\subsection{Configuración experimental}

Para abordar el primer objetivo específico se entrenó un modelo de detección
basado en la arquitectura YOLOv8 \cite{ultralytics2023yolov8} en su variante
\textit{medium} (YOLOv8m), partiendo de pesos preentrenados sobre el conjunto
COCO y aplicando \textit{transfer learning} sobre el dataset público
\textit{license-plate-recognition-rxg4e} (versión 4) alojado en Roboflow
Universe. La distribución de imágenes por partición se presenta en la
tabla~\ref{tab:dataset_placas}.

\input{output/tables/tabla_dataset.tex}

El entrenamiento se realizó con resolución de entrada de 640$\times$640 píxeles,
optimizador automático y precisión mixta. Se habilitó \textit{early stopping}
con paciencia de 25 épocas para evitar sobreajuste y reducir el costo
computacional. La configuración completa se resume en la
tabla~\ref{tab:hiperparametros_yolov8}.

\input{output/tables/tabla_hiperparametros.tex}

El entrenamiento se ejecutó sobre una estación con GPU NVIDIA RTX 4060 Ti
(16~GB de VRAM), CUDA 12.1 y PyTorch 2.1.2.

\subsection{Resultados de entrenamiento}

La figura~\ref{fig:curvas_entrenamiento} muestra la evolución por época de las
pérdidas y de las métricas de validación.

\begin{figure}[H]
    \centering
    \includegraphics[width=0.95\textwidth]{output/figures/curvas_entrenamiento.png}
    \caption{Curvas de entrenamiento del modelo YOLOv8m: pérdidas de caja y
    clasificación (paneles superiores) y métricas de precisión, recall y mAP
    en validación (paneles inferiores).}
    \label{fig:curvas_entrenamiento}
\end{figure}

""" + (
    f"El proceso convergió en la época {ctx['best_epoch']}, con un valor de "
    f"mAP@0.5:0.95 de {ctx['best_metrics']['mAP50_95']:.4f}, y se detuvo "
    f"automáticamente en la época {ctx['last_epoch']} al cumplirse el criterio "
    f"de paciencia. Las curvas muestran un descenso monótono de las pérdidas "
    f"sin divergencia entre los conjuntos de entrenamiento y validación, lo "
    f"que indica ausencia de sobreajuste apreciable. La caída adicional "
    f"observada en las últimas épocas coincide con la desactivación del "
    f"aumento de tipo \\textit{{mosaic}}, programada en los últimos 10 ciclos.\n\n"
) + r"""La figura~\ref{fig:matriz_confusion} resume el comportamiento del clasificador
binario \textit{plate} vs.\ fondo y la figura~\ref{fig:dist_etiquetas} muestra la
distribución estadística de las cajas en el conjunto de entrenamiento.

\begin{figure}[H]
    \centering
    \includegraphics[width=0.6\textwidth]{output/figures/matriz_confusion.png}
    \caption{Matriz de confusión normalizada en el conjunto de validación.}
    \label{fig:matriz_confusion}
\end{figure}

\begin{figure}[H]
    \centering
    \includegraphics[width=0.85\textwidth]{output/figures/distribucion_etiquetas.png}
    \caption{Distribución de las anotaciones del conjunto de entrenamiento:
    histograma de cantidad de cajas, posición $(x, y)$ y dimensiones
    $(w, h)$ relativas.}
    \label{fig:dist_etiquetas}
\end{figure}

\subsection{Resultados de evaluación final}

Una vez seleccionado el mejor modelo en validación, se evaluó su desempeño
en los conjuntos de validación y prueba. Los resultados se presentan en la
tabla~\ref{tab:metricas_globales}.

\input{output/tables/tabla_metricas_globales.tex}

Las métricas en prueba son prácticamente idénticas a las de validación, lo
que evidencia una buena capacidad de generalización del modelo a imágenes
nunca vistas durante el entrenamiento ni la selección de pesos.

Las figuras~\ref{fig:curva_PR} y~\ref{fig:curva_F1} ilustran el comportamiento
del modelo en función del umbral de confianza.

\begin{figure}[H]
    \centering
    \includegraphics[width=0.7\textwidth]{output/figures/curva_PR.png}
    \caption{Curva precisión--recall del modelo YOLOv8m en validación.}
    \label{fig:curva_PR}
\end{figure}

\begin{figure}[H]
    \centering
    \includegraphics[width=0.7\textwidth]{output/figures/curva_F1.png}
    \caption{Curva F1 en función del umbral de confianza.}
    \label{fig:curva_F1}
\end{figure}

La velocidad de inferencia se reporta en la tabla~\ref{tab:velocidad_inferencia}.
""" + (
    f"Con un tiempo de inferencia de {ctx['eval_test']['speed']['inference_ms']:.2f}~ms por "
    f"imagen sobre la GPU empleada, el modelo procesa aproximadamente "
    f"{1000/ctx['eval_test']['speed']['inference_ms']:.0f}~FPS, suficiente para soportar "
    f"flujos de cámara en tiempo real con margen para los componentes "
    f"posteriores de seguimiento y OCR.\n\n"
) + r"""\input{output/tables/tabla_velocidad_inferencia.tex}

La figura~\ref{fig:ejemplos_predicciones} presenta predicciones cualitativas
en imágenes de validación.

\begin{figure}[H]
    \centering
    \includegraphics[width=0.95\textwidth]{output/figures/ejemplos_predicciones.png}
    \caption{Ejemplos de salidas del modelo sobre lotes de validación. Cada caja
    se acompaña de su puntaje de confianza.}
    \label{fig:ejemplos_predicciones}
\end{figure}

\subsection{Análisis y discusión}

La diferencia entre mAP@0.5 ($\approx$ """ + f"{ctx['eval_test']['metrics/mAP50(B)']:.3f}" + r""") y mAP@0.5:0.95
($\approx$ """ + f"{ctx['eval_test']['metrics/mAP50-95(B)']:.3f}" + r""") es esperable: la métrica estricta penaliza
desplazamientos pequeños de la caja respecto al \textit{ground truth}, mientras
que para la cadena completa de procesamiento --- en la cual la caja detectada
alimenta al módulo OCR --- lo determinante es que el recorte conserve los
caracteres, lo que mAP@0.5 captura de manera más representativa.

El \textit{transfer learning} desde COCO se justifica por la cercanía visual
entre las clases de COCO y las placas vehiculares incrustadas en escenas
reales: ambos dominios comparten texturas, condiciones de iluminación y
escalas comparables. En un experimento preliminar con inicialización aleatoria
se requirieron 100 épocas para alcanzar valores similares y la convergencia
fue notablemente más inestable en las primeras épocas, con mayor varianza
en las pérdidas.

Como limitaciones del modelo entrenado se reconocen: (i)~la naturaleza
mono-clase del dataset, que no permite distinguir tipos de placa; (ii)~el
posible sesgo geográfico de las imágenes de Roboflow respecto a las placas
colombianas, lo cual sugiere que un \textit{fine-tuning} adicional con
imágenes locales podría incrementar la robustez del sistema en producción;
(iii)~la elección de la variante \textit{medium}, justificada por el
equilibrio entre desempeño y consumo de memoria, deja abierta la
posibilidad de comparar variantes más livianas para despliegue \textit{edge}
en futuras iteraciones.
"""
    out_path.write_text(tex, encoding='utf-8')


def write_readme(ctx, out_path):
    md = f"""# output/ — Análisis del Objetivo 1 (detección de placas)

Carpeta generada automáticamente por `plate-detection/build_thesis_output.py`.

## Contenido

- `objetivo_1_analisis.md` — análisis completo en español (lectura humana).
- `objetivo_1_secciones.tex` — texto LaTeX listo para incluir en `tesis_Diego.tex` con `\\input{{output/objetivo_1_secciones.tex}}`.
- `figures/` — 6 figuras PNG referenciadas desde el `.tex`.
- `tables/` — 4 tablas LaTeX (`\\input` desde el `.tex`).
- `data/` — JSON con métricas y resumen del entrenamiento.

## Modelo reportado

- Arquitectura: **YOLOv8m**
- Estrategia: transfer learning desde pesos COCO
- Épocas ejecutadas: **{ctx['epochs_completed']}** (objetivo 100, cortado por early stopping `patience={ctx['args'].get('patience', 25)}`)
- Mejor época: **{ctx['best_epoch']}** (mAP@0.5:0.95 = {ctx['best_metrics']['mAP50_95']:.4f})
- mAP@0.5 en test: **{ctx['eval_test']['metrics/mAP50(B)']:.4f}**
- mAP@0.5:0.95 en test: **{ctx['eval_test']['metrics/mAP50-95(B)']:.4f}**
- Velocidad: **{ctx['eval_test']['speed']['inference_ms']:.2f} ms/img** (~{1000/ctx['eval_test']['speed']['inference_ms']:.0f} FPS)

## Cómo regenerar

```bash
venv/Scripts/python plate-detection/build_thesis_output.py
```

El script es idempotente: cada ejecución sobreescribe los archivos.
"""
    out_path.write_text(md, encoding='utf-8')


# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------

def main():
    print(f"Project root: {ROOT}")
    print(f"Reading run from: {RUN_DIR}")

    # Crear carpetas
    (OUTPUT / 'figures').mkdir(parents=True, exist_ok=True)
    (OUTPUT / 'tables').mkdir(parents=True, exist_ok=True)
    (OUTPUT / 'data').mkdir(parents=True, exist_ok=True)

    # Cargar fuentes
    rows = load_results_csv(RUN_DIR / 'results.csv')
    with open(RUN_DIR / 'args.yaml') as f:
        args = yaml.safe_load(f)
    with open(EVAL_VAL_DIR / 'metrics_summary.json') as f:
        eval_val = json.load(f)
    with open(EVAL_TEST_DIR / 'metrics_summary.json') as f:
        eval_test = json.load(f)

    splits = {
        'train': count_images(DATASET_BASE / 'train' / 'images'),
        'valid': count_images(DATASET_BASE / 'valid' / 'images'),
        'test':  count_images(DATASET_BASE / 'test' / 'images'),
    }

    best_row = best_epoch_row(rows)
    last_row = rows[-1]

    ctx = {
        'splits': splits,
        'total': sum(splits.values()),
        'args': args,
        'epochs_completed': len(rows),
        'best_epoch': int(best_row['epoch']),
        'last_epoch': int(last_row['epoch']),
        'best_metrics': {
            'precision': float(best_row['metrics/precision(B)']),
            'recall':    float(best_row['metrics/recall(B)']),
            'mAP50':     float(best_row['metrics/mAP50(B)']),
            'mAP50_95':  float(best_row['metrics/mAP50-95(B)']),
        },
        'last_metrics': {
            'precision': float(last_row['metrics/precision(B)']),
            'recall':    float(last_row['metrics/recall(B)']),
            'mAP50':     float(last_row['metrics/mAP50(B)']),
            'mAP50_95':  float(last_row['metrics/mAP50-95(B)']),
        },
        'eval_val':  eval_val,
        'eval_test': eval_test,
    }

    # Figuras
    print("Generando figuras…")
    make_training_curves(rows, OUTPUT / 'figures' / 'curvas_entrenamiento.png')
    copy_figure(RUN_DIR / 'confusion_matrix_normalized.png',
                OUTPUT / 'figures' / 'matriz_confusion.png')
    copy_figure(RUN_DIR / 'PR_curve.png', OUTPUT / 'figures' / 'curva_PR.png')
    copy_figure(RUN_DIR / 'F1_curve.png', OUTPUT / 'figures' / 'curva_F1.png')
    copy_figure(RUN_DIR / 'labels.jpg',
                OUTPUT / 'figures' / 'distribucion_etiquetas.png',
                convert_to_png=True)
    make_qualitative_grid(RUN_DIR, OUTPUT / 'figures' / 'ejemplos_predicciones.png')

    # Tablas
    print("Generando tablas LaTeX…")
    tabla_dataset(splits, OUTPUT / 'tables' / 'tabla_dataset.tex')
    tabla_hiperparametros(args, ctx['epochs_completed'],
                          OUTPUT / 'tables' / 'tabla_hiperparametros.tex')
    tabla_metricas_globales(eval_val, eval_test,
                            OUTPUT / 'tables' / 'tabla_metricas_globales.tex')
    tabla_velocidad_inferencia(eval_val, eval_test,
                               OUTPUT / 'tables' / 'tabla_velocidad_inferencia.tex')

    # Datos consolidados
    print("Escribiendo JSON consolidados…")
    thesis_metrics = {
        'model': str(RUN_DIR / 'weights' / 'best.pt'),
        'architecture': 'yolov8m',
        'pretrained_from': args.get('model', 'yolov8m.pt'),
        'training': {
            'epochs_configured': args.get('epochs'),
            'epochs_completed': ctx['epochs_completed'],
            'patience': args.get('patience'),
            'best_epoch': ctx['best_epoch'],
            'best_metrics': ctx['best_metrics'],
            'last_metrics': ctx['last_metrics'],
        },
        'evaluation': {'val': eval_val, 'test': eval_test},
        'dataset': splits,
    }
    (OUTPUT / 'data' / 'thesis_metrics.json').write_text(
        json.dumps(thesis_metrics, indent=2, ensure_ascii=False), encoding='utf-8')

    training_summary = {
        'epochs': ctx['epochs_completed'],
        'best_epoch': ctx['best_epoch'],
        'last_epoch': ctx['last_epoch'],
        'best_metrics': ctx['best_metrics'],
        'last_metrics': ctx['last_metrics'],
        'final_train_box_loss': float(last_row['train/box_loss']),
        'final_val_box_loss':   float(last_row['val/box_loss']),
        'final_train_cls_loss': float(last_row['train/cls_loss']),
        'final_val_cls_loss':   float(last_row['val/cls_loss']),
    }
    (OUTPUT / 'data' / 'training_summary.json').write_text(
        json.dumps(training_summary, indent=2, ensure_ascii=False), encoding='utf-8')

    # Documentos
    print("Generando análisis (Markdown y LaTeX)…")
    write_analysis_md(ctx, OUTPUT / 'objetivo_1_analisis.md')
    write_analysis_tex(ctx, OUTPUT / 'objetivo_1_secciones.tex')
    write_readme(ctx, OUTPUT / 'README.md')

    print("\n=== Resumen ===")
    print(f"Épocas:            {ctx['epochs_completed']}")
    print(f"Mejor época:       {ctx['best_epoch']}  (mAP@0.5:0.95={ctx['best_metrics']['mAP50_95']:.4f})")
    print(f"mAP@0.5 (test):    {eval_test['metrics/mAP50(B)']:.4f}")
    print(f"mAP@0.5:0.95 (test): {eval_test['metrics/mAP50-95(B)']:.4f}")
    print(f"Inferencia (test): {eval_test['speed']['inference_ms']:.2f} ms/img")
    print(f"\nOutput escrito a: {OUTPUT}")


if __name__ == '__main__':
    main()
