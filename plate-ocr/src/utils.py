"""Helpers de normalización y métricas para placas colombianas (XXX###)."""

import re
from pathlib import Path

import yaml

# Mapeos para corregir confusiones comunes del OCR.
# Se aplican posicionalmente: las primeras 3 deben ser letras, las últimas 3 dígitos.
DICT_CHAR_TO_INT = {'O': '0', 'I': '1', 'J': '3', 'A': '4', 'G': '6', 'S': '5', 'B': '8', 'Z': '2'}
DICT_INT_TO_CHAR = {'0': 'O', '1': 'I', '3': 'J', '4': 'A', '6': 'G', '5': 'S', '8': 'B', '2': 'Z'}

PLATE_PATTERN = re.compile(r'^[A-Z]{3}\d{3}$')


def normalize_colombian_plate(text: str) -> str:
    """Normaliza un texto crudo a placa colombiana XXX### o '' si no es viable.

    Pasos:
      1. Mayúsculas, deja solo [A-Z0-9].
      2. Si quedan ≥ 6 caracteres, busca la primera ventana de 6 que tenga 3
         letras (o convertibles) seguidas de 3 dígitos (o convertibles) y la
         normaliza posicionalmente.
      3. Si nada calza, retorna ''.
    """
    if text is None:
        return ''
    cleaned = re.sub(r'[^A-Z0-9]', '', text.upper())
    # Cap defensivo: si el texto alfanumérico es mucho más largo que una placa,
    # es prosa o alucinación del modelo (ej. eco del prompt) — devolvemos vacío
    # en vez de extraer una ventana "plausible" de seis caracteres del medio.
    if len(cleaned) < 6 or len(cleaned) > 15:
        return ''
    for i in range(0, len(cleaned) - 5):
        window = cleaned[i:i + 6]
        normalized = _coerce_to_plate(window)
        if normalized and PLATE_PATTERN.match(normalized):
            return normalized
    return ''


def _coerce_to_plate(window: str) -> str:
    """Aplica DICT_INT_TO_CHAR en pos 0-2 y DICT_CHAR_TO_INT en pos 3-5."""
    out = []
    for i, ch in enumerate(window):
        if i < 3:  # debería ser letra
            if ch.isalpha():
                out.append(ch)
            elif ch in DICT_INT_TO_CHAR:
                out.append(DICT_INT_TO_CHAR[ch])
            else:
                return ''
        else:  # debería ser dígito
            if ch.isdigit():
                out.append(ch)
            elif ch in DICT_CHAR_TO_INT:
                out.append(DICT_CHAR_TO_INT[ch])
            else:
                return ''
    return ''.join(out)


def is_valid_plate(text: str) -> bool:
    return bool(PLATE_PATTERN.match(text or ''))


def cer(predicted: str, reference: str) -> float:
    """Character Error Rate (Levenshtein normalizado por largo de la referencia).

    - Si reference == '' y predicted == '' → 0.
    - Si reference == '' y predicted != '' → len(predicted) (cada char es una inserción).
    - Si reference != '' → distancia / len(reference).
    """
    try:
        from Levenshtein import distance
    except ImportError as exc:
        raise ImportError(
            "python-Levenshtein no instalado. Corre: pip install -r plate-ocr/requirements_ocr.txt"
        ) from exc

    if not reference:
        return float(len(predicted or ''))
    return distance(predicted or '', reference) / len(reference)


def load_config(config_path: Path) -> dict:
    with open(config_path, encoding='utf-8') as f:
        return yaml.safe_load(f)


def project_root() -> Path:
    """Raíz del módulo plate-ocr (dos niveles arriba de src/utils.py)."""
    return Path(__file__).resolve().parent.parent


def repo_root() -> Path:
    """Raíz del repo Tesis (un nivel arriba de plate-ocr/)."""
    return project_root().parent
