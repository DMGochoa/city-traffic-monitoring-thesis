"""Wrappers de los tres motores de OCR con interfaz uniforme.

Todos exponen `predict(image_path) -> OCRResult` y tienen un atributo `name`.
Inicialización pesada (cargar modelo, abrir conexión) ocurre lazy en `predict`
o en una llamada explícita a `_lazy_init()`.
"""

import base64
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from utils import normalize_colombian_plate


@dataclass
class OCRResult:
    raw_text: str = ''
    normalized: str = ''
    confidence: float | None = None
    latency_ms: float = 0.0
    error: str = ''
    extra: dict = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Tesseract
# ---------------------------------------------------------------------------

class TesseractEngine:
    name = 'tesseract'

    def __init__(self, psm: int = 7, whitelist: str = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789'):
        self.psm = psm
        self.whitelist = whitelist
        self._ready = False

    def _lazy_init(self):
        if self._ready:
            return
        # pytesseract usa el ejecutable Tesseract instalado en el sistema.
        # En Windows suele estar en C:\Program Files\Tesseract-OCR\tesseract.exe
        import pytesseract  # noqa: F401  (lazy import; valida que está instalado)
        default_win = Path(r'C:\Program Files\Tesseract-OCR\tesseract.exe')
        if os.name == 'nt' and default_win.exists():
            pytesseract.pytesseract.tesseract_cmd = str(default_win)
        self._ready = True

    def predict(self, image_path: Path) -> OCRResult:
        try:
            self._lazy_init()
            import pytesseract
            from PIL import Image, ImageOps
        except Exception as exc:
            return OCRResult(error=f"init_error: {exc}")

        config = f"--psm {self.psm} -c tessedit_char_whitelist={self.whitelist}"
        t0 = time.perf_counter()
        try:
            with Image.open(image_path) as img:
                # Preprocesamiento: grayscale + upscale a altura mínima de 100 px
                # + autocontrast. Las placas extraídas del video suelen ser muy
                # pequeñas (30-100 px de alto) y Tesseract necesita ~300 DPI.
                gray = ImageOps.grayscale(img)
                gray = ImageOps.autocontrast(gray)
                min_h = 100
                if gray.height < min_h:
                    scale = min_h / gray.height
                    new_size = (int(gray.width * scale), min_h)
                    gray = gray.resize(new_size, Image.LANCZOS)
                raw = pytesseract.image_to_string(gray, config=config)
        except Exception as exc:
            return OCRResult(
                latency_ms=(time.perf_counter() - t0) * 1000,
                error=f"runtime_error: {exc}",
            )
        latency = (time.perf_counter() - t0) * 1000
        raw = raw.strip()
        return OCRResult(
            raw_text=raw,
            normalized=normalize_colombian_plate(raw),
            confidence=None,
            latency_ms=latency,
        )


# ---------------------------------------------------------------------------
# EasyOCR
# ---------------------------------------------------------------------------

class EasyOcrEngine:
    name = 'easyocr'

    def __init__(self, languages: list[str] | None = None, gpu: bool = True):
        self.languages = languages or ['en']
        self.gpu = gpu
        self._reader: Any = None

    def _lazy_init(self):
        if self._reader is not None:
            return
        import contextlib
        import io
        import easyocr
        # Silenciar stdout durante la inicialización: easyocr imprime una barra
        # de progreso con bloques unicode (█) que rompe en Windows console con
        # encoding cp1252 ('charmap' codec can't encode '█').
        buf = io.StringIO()
        try:
            with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
                self._reader = easyocr.Reader(self.languages, gpu=self.gpu)
        except Exception:
            with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
                self._reader = easyocr.Reader(self.languages, gpu=False)

    def predict(self, image_path: Path) -> OCRResult:
        try:
            self._lazy_init()
        except Exception as exc:
            return OCRResult(error=f"init_error: {exc}")

        t0 = time.perf_counter()
        try:
            detections = self._reader.readtext(str(image_path))
        except Exception as exc:
            return OCRResult(
                latency_ms=(time.perf_counter() - t0) * 1000,
                error=f"runtime_error: {exc}",
            )
        latency = (time.perf_counter() - t0) * 1000

        if not detections:
            return OCRResult(latency_ms=latency)

        # Quedarse con el detection de mayor score
        best = max(detections, key=lambda d: d[2])
        _, raw, score = best
        raw = (raw or '').strip()
        return OCRResult(
            raw_text=raw,
            normalized=normalize_colombian_plate(raw),
            confidence=float(score),
            latency_ms=latency,
        )


# ---------------------------------------------------------------------------
# LM Studio (modelo multimodal vía API compatible OpenAI)
# ---------------------------------------------------------------------------

LMSTUDIO_PROMPT = (
    "Eres un sistema de reconocimiento de placas vehiculares colombianas. "
    "Devuelve EXCLUSIVAMENTE la placa en formato XXX### "
    "(3 letras mayúsculas seguidas de 3 dígitos), o cadena vacía si no se "
    "lee con claridad. No agregues explicaciones, comillas ni espacios."
)


class LMStudioVisionEngine:
    """Engine genérico para cualquier modelo multimodal servido por LM Studio.

    Se distingue por su atributo `name` (clave en config y en predictions.csv) y
    por el `model_id` que se envía al servidor.
    """

    def __init__(self, name: str, model_id: str = '', timeout_s: float = 30.0,
                 max_retries: int = 2, max_tokens: int = 32):
        self.name = name
        self._configured_model_id = model_id
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        self.max_tokens = max_tokens
        self._client: Any = None
        self._model_id: str = ''

    def _lazy_init(self):
        if self._client is not None:
            return
        from openai import OpenAI

        base_url = os.getenv('LMSTUDIO_BASE_URL', 'http://localhost:1234/v1')
        api_key = os.getenv('LMSTUDIO_API_KEY', 'lm-studio')
        # Prioridad: config (constructor) > env var > auto-detect
        model_id = (self._configured_model_id
                    or os.getenv('LMSTUDIO_MODEL', '')).strip()

        self._client = OpenAI(base_url=base_url, api_key=api_key, timeout=self.timeout_s)

        if not model_id:
            try:
                models = self._client.models.list()
                if models.data:
                    model_id = models.data[0].id
            except Exception as exc:
                raise RuntimeError(
                    f"Engine '{self.name}': no se pudo listar modelos LM Studio: {exc}"
                ) from exc
        if not model_id:
            raise RuntimeError(
                f"Engine '{self.name}': no hay modelo configurado ni cargado en LM Studio."
            )
        self._model_id = model_id

    def predict(self, image_path: Path) -> OCRResult:
        try:
            self._lazy_init()
        except Exception as exc:
            return OCRResult(error=f"init_error: {exc}")

        with open(image_path, 'rb') as f:
            b64 = base64.b64encode(f.read()).decode('ascii')
        data_url = f"data:image/png;base64,{b64}"

        last_exc: Exception | None = None
        t0 = time.perf_counter()
        for attempt in range(self.max_retries + 1):
            try:
                resp = self._client.chat.completions.create(
                    model=self._model_id,
                    messages=[{
                        'role': 'user',
                        'content': [
                            {'type': 'text', 'text': LMSTUDIO_PROMPT},
                            {'type': 'image_url', 'image_url': {'url': data_url}},
                        ],
                    }],
                    max_tokens=self.max_tokens,
                    temperature=0.0,
                )
                latency = (time.perf_counter() - t0) * 1000
                raw = (resp.choices[0].message.content or '').strip()
                return OCRResult(
                    raw_text=raw,
                    normalized=normalize_colombian_plate(raw),
                    confidence=None,
                    latency_ms=latency,
                    extra={'model': self._model_id, 'attempts': attempt + 1},
                )
            except Exception as exc:
                last_exc = exc
                continue
        latency = (time.perf_counter() - t0) * 1000
        return OCRResult(latency_ms=latency, error=f"runtime_error: {last_exc}")


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------

def build_engines(cfg_ocr: dict, names: list[str]) -> list:
    """Construye los engines pedidos. Para los engines de LM Studio, lee
    `lmstudio_model` del bloque del engine en el config (cualquier engine que
    tenga esa clave se trata como LMStudioVisionEngine).
    """
    def _build_lmstudio(name: str):
        sub = cfg_ocr[name]
        return LMStudioVisionEngine(
            name=name,
            model_id=sub.get('lmstudio_model', ''),
            timeout_s=float(sub.get('timeout_s', 30.0)),
            max_retries=int(sub.get('max_retries', 2)),
            max_tokens=int(sub.get('max_tokens', 32)),
        )

    out = []
    for n in names:
        if n not in cfg_ocr:
            raise ValueError(f"Engine desconocido: '{n}'. No está en config_ocr.yaml -> ocr")
        sub = cfg_ocr[n]
        if n == 'tesseract':
            out.append(TesseractEngine(
                psm=int(sub['psm']),
                whitelist=sub['whitelist'],
            ))
        elif n == 'easyocr':
            out.append(EasyOcrEngine(
                languages=sub['languages'],
                gpu=bool(sub['gpu']),
            ))
        elif 'lmstudio_model' in sub or n in {'gemma', 'olmocr'}:
            out.append(_build_lmstudio(n))
        else:
            raise ValueError(
                f"Engine '{n}': tipo no reconocido. Para LM Studio agregá `lmstudio_model`."
            )
    return out
