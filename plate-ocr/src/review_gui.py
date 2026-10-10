"""Pipeline 3 — GUI tkinter para etiquetar ground truth de cada crop.

Layout:
  - Imagen del crop a tamaño legible (preserva aspect ratio).
  - Predicciones de los 3 motores en gris (no editables).
  - Entry para tipear la placa real (XXX###) o vacío si no es legible.
  - Atajos: Enter=guardar, Ctrl+Z=atrás, Esc=salir.

Cada respuesta se appendea inmediatamente a reviewed.csv. Cerrar y reabrir
continúa donde quedó (skipea crops ya revisados).
"""

import csv
import sys
import time
import tkinter as tk
from pathlib import Path
from tkinter import messagebox, ttk

from PIL import Image, ImageTk

from utils import is_valid_plate, project_root, repo_root


REVIEW_COLS = ['crop_path', 'track_id', 'ground_truth', 'reviewer_ts']
MAX_DISPLAY_SIZE = (900, 500)  # ancho, alto máximos del canvas


def load_predictions(pred_path: Path) -> dict[str, dict[str, str]]:
    """Devuelve {crop_path: {engine: normalized_or_raw}}."""
    out: dict[str, dict[str, str]] = {}
    if not pred_path.exists():
        return out
    with open(pred_path, newline='', encoding='utf-8') as f:
        for row in csv.DictReader(f):
            disp = row['normalized'] if row['normalized'] else f"({row['raw_text']!r})" if row['raw_text'] else '—'
            out.setdefault(row['crop_path'], {})[row['engine']] = disp
    return out


def load_reviewed(review_path: Path) -> set[str]:
    if not review_path.exists():
        return set()
    with open(review_path, newline='', encoding='utf-8') as f:
        return {row['crop_path'] for row in csv.DictReader(f)}


def append_review(review_path: Path, row: dict):
    new_file = not review_path.exists()
    with open(review_path, 'a', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=REVIEW_COLS)
        if new_file:
            w.writeheader()
        w.writerow({k: row.get(k, '') for k in REVIEW_COLS})


def remove_last_review(review_path: Path) -> dict | None:
    if not review_path.exists():
        return None
    with open(review_path, newline='', encoding='utf-8') as f:
        rows = list(csv.DictReader(f))
    if not rows:
        return None
    last = rows[-1]
    rows = rows[:-1]
    with open(review_path, 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=REVIEW_COLS)
        w.writeheader()
        w.writerows(rows)
    return last


class ReviewApp:
    def __init__(self, root_tk: tk.Tk, tracks: list[dict], predictions: dict,
                 review_path: Path, repo: Path):
        self.root_tk = root_tk
        self.tracks = tracks
        self.predictions = predictions
        self.review_path = review_path
        self.repo = repo
        self.idx = 0
        self.tk_image = None  # Hold reference to avoid GC

        self._build_ui()
        self._refresh()

    def _build_ui(self):
        self.root_tk.title("Revisión manual de placas — plate-ocr")

        # Counter / progress
        top = ttk.Frame(self.root_tk, padding=8)
        top.pack(fill='x')
        self.counter_var = tk.StringVar()
        ttk.Label(top, textvariable=self.counter_var, font=('Segoe UI', 11, 'bold')).pack(side='left')
        self.progress = ttk.Progressbar(top, mode='determinate', length=300)
        self.progress.pack(side='right', padx=8)

        # Canvas para la imagen
        body = ttk.Frame(self.root_tk, padding=8)
        body.pack(fill='both', expand=True)
        self.canvas = tk.Canvas(body, width=MAX_DISPLAY_SIZE[0], height=MAX_DISPLAY_SIZE[1],
                                bg='#222', highlightthickness=0)
        self.canvas.pack()

        # Predicciones (gris)
        self.preds_var = tk.StringVar()
        ttk.Label(body, textvariable=self.preds_var, foreground='#666',
                  font=('Consolas', 11)).pack(anchor='w', pady=(8, 0))

        # Entry para ground truth
        bottom = ttk.Frame(self.root_tk, padding=8)
        bottom.pack(fill='x')
        ttk.Label(bottom, text="Placa real (XXX### o vacío):",
                  font=('Segoe UI', 11)).pack(side='left')
        self.entry_var = tk.StringVar()
        self.entry = tk.Entry(bottom, textvariable=self.entry_var,
                              font=('Consolas', 16, 'bold'), width=12,
                              justify='center')
        self.entry.pack(side='left', padx=8)
        self.entry_var.trace_add('write', self._on_entry_change)

        ttk.Button(bottom, text="Guardar (Enter)", command=self._save_and_next).pack(side='left', padx=4)
        ttk.Button(bottom, text="Vacío", command=self._save_empty).pack(side='left', padx=4)
        ttk.Button(bottom, text="Saltar", command=self._skip).pack(side='left', padx=4)
        ttk.Button(bottom, text="Atrás (Ctrl+Z)", command=self._undo).pack(side='left', padx=4)
        ttk.Button(bottom, text="Salir (Esc)", command=self.root_tk.destroy).pack(side='right', padx=4)

        # Atajos
        self.root_tk.bind('<Return>', lambda e: self._save_and_next())
        self.root_tk.bind('<Escape>', lambda e: self.root_tk.destroy())
        self.root_tk.bind('<Control-z>', lambda e: self._undo())

        self.entry.focus_set()

    # -- UI helpers -----------------------------------------------------------

    def _on_entry_change(self, *_):
        text = self.entry_var.get().upper()
        if text != self.entry_var.get():
            self.entry_var.set(text)
            return
        if not text:
            self.entry.config(bg='white')
        elif is_valid_plate(text):
            self.entry.config(bg='#c8f7c5')  # verde suave
        else:
            self.entry.config(bg='#ffd5d5')  # rojo suave

    def _refresh(self):
        n = len(self.tracks)
        if self.idx >= n:
            messagebox.showinfo("Listo", f"Todos los crops revisados ({n}).")
            self.root_tk.destroy()
            return
        track = self.tracks[self.idx]
        self.counter_var.set(f"Crop {self.idx + 1} / {n}  —  track_id={track['track_id']}")
        self.progress['maximum'] = n
        self.progress['value'] = self.idx

        # Cargar imagen
        crop_abs = (self.repo / track['crop_path']).resolve()
        try:
            with Image.open(crop_abs) as img:
                img = img.copy()
                img.thumbnail(MAX_DISPLAY_SIZE)
                self.tk_image = ImageTk.PhotoImage(img)
            self.canvas.delete('all')
            self.canvas.create_image(MAX_DISPLAY_SIZE[0] // 2, MAX_DISPLAY_SIZE[1] // 2,
                                     image=self.tk_image, anchor='center')
        except Exception as exc:
            self.canvas.delete('all')
            self.canvas.create_text(MAX_DISPLAY_SIZE[0] // 2, MAX_DISPLAY_SIZE[1] // 2,
                                    text=f"Error cargando imagen:\n{exc}",
                                    fill='white', font=('Segoe UI', 12))

        # Predicciones
        preds = self.predictions.get(track['crop_path'], {})
        parts = [f"{name:>9s}: {preds.get(name, '—')}"
                 for name in ('tesseract', 'easyocr', 'gemma')]
        self.preds_var.set('   |   '.join(parts))

        # Reset entry
        self.entry_var.set('')
        self.entry.config(bg='white')
        self.entry.focus_set()

    # -- Acciones -------------------------------------------------------------

    def _save_and_next(self):
        text = self.entry_var.get().strip().upper()
        if text and not is_valid_plate(text):
            ok = messagebox.askyesno(
                "Formato inválido",
                f"'{text}' no es XXX###. ¿Guardar igual?",
            )
            if not ok:
                return
        self._save(text)

    def _save_empty(self):
        self._save('')

    def _save(self, ground_truth: str):
        track = self.tracks[self.idx]
        append_review(self.review_path, {
            'crop_path': track['crop_path'],
            'track_id': track['track_id'],
            'ground_truth': ground_truth,
            'reviewer_ts': time.strftime('%Y-%m-%dT%H:%M:%S'),
        })
        self.idx += 1
        self._refresh()

    def _skip(self):
        self.idx += 1
        self._refresh()

    def _undo(self):
        # Si el último review corresponde al crop anterior, lo borramos del CSV
        # y volvemos atrás. Si no, solo retrocede sin tocar el CSV.
        if self.idx > 0:
            self.idx -= 1
            track = self.tracks[self.idx]
            last = remove_last_review(self.review_path)
            if last and last['crop_path'] != track['crop_path']:
                # No estaba revisado, lo restauramos
                append_review(self.review_path, last)
        self._refresh()


def main() -> int:
    root = project_root()
    repo = repo_root()
    tracks_csv = root / 'data' / 'trusted' / 'tracks.csv'
    pred_csv = root / 'data' / 'refined' / 'predictions.csv'
    review_csv = root / 'data' / 'refined' / 'reviewed.csv'
    review_csv.parent.mkdir(parents=True, exist_ok=True)

    if not tracks_csv.exists():
        sys.exit(f"No existe {tracks_csv}. Corré primero extract_crops.py")

    with open(tracks_csv, newline='', encoding='utf-8') as f:
        all_tracks = list(csv.DictReader(f))

    reviewed = load_reviewed(review_csv)
    pending = [t for t in all_tracks if t['crop_path'] not in reviewed]

    if not pending:
        print(f"Todos los crops ya revisados ({len(all_tracks)}).")
        return 0

    print(f"Revisando {len(pending)} de {len(all_tracks)} crops…")
    predictions = load_predictions(pred_csv)

    root_tk = tk.Tk()
    ReviewApp(root_tk, pending, predictions, review_csv, repo)
    root_tk.mainloop()
    return 0


if __name__ == '__main__':
    sys.exit(main())
