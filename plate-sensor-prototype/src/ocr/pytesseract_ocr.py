import pytesseract
import cv2
import numpy as np
import re
from typing import Optional, List, Tuple

PLATE_REGEX = re.compile(r'^[A-Z]{3}[0-9]{3}$')

class PlateOCR:
    def __init__(self, psm: int = 7, oem: int = 3, lang: str = 'eng', mode: str = 'basic', strict_pattern: bool = True, upscale_height: int = 160):
        self.base_config = f'--oem {oem} --psm {psm}'
        self.lang = lang
        self.mode = mode  # basic | segmented | auto
        self.strict_pattern = strict_pattern
        self.upscale_height = upscale_height

    def _preprocess(self, img):
        # Upscale manteniendo aspecto si altura menor a objetivo
        h, w = img.shape[:2]
        if h < self.upscale_height:
            scale = self.upscale_height / h
            new_w = int(w * scale)
            img = cv2.resize(img, (new_w, self.upscale_height), interpolation=cv2.INTER_LANCZOS4)
        gray = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)
        # Suavizado ligero
        gray_blur = cv2.GaussianBlur(gray, (3,3), 0)
        # Unsharp mask para realzar bordes
        sharp = cv2.addWeighted(gray, 1.5, gray_blur, -0.5, 0)
        # Filtro bilateral para reducir ruido preservando bordes
        sharp = cv2.bilateralFilter(sharp, 7, 40, 40)
        # Normalización contraste adaptativo
        clahe = cv2.createCLAHE(clipLimit=2.0, tileGridSize=(8,8))
        sharp = clahe.apply(sharp)
        # Umbral adaptativo + Otsu combinado (tomar intersección)
        otsu_thr, otsu = cv2.threshold(sharp, 0, 255, cv2.THRESH_BINARY + cv2.THRESH_OTSU)
        adapt = cv2.adaptiveThreshold(sharp, 255, cv2.ADAPTIVE_THRESH_GAUSSIAN_C, cv2.THRESH_BINARY, 31, 5)
        bin_img = cv2.bitwise_and(otsu, adapt)
        # Morfología ligera para cerrar huecos finos
        kernel = cv2.getStructuringElement(cv2.MORPH_RECT, (2,2))
        bin_img = cv2.morphologyEx(bin_img, cv2.MORPH_CLOSE, kernel, iterations=1)
        return bin_img

    def _segment_characters(self, thresh) -> List[np.ndarray]:
        # Invertir si la mayoría de fondo está blanco
        if np.mean(thresh) > 127:
            thresh = 255 - thresh
        contours, _ = cv2.findContours(thresh, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)
        chars = []
        H, W = thresh.shape
        for c in contours:
            x, y, w, h = cv2.boundingRect(c)
            if h < 0.3 * H or w < 0.02 * W:  # filtrar ruido
                continue
            roi = thresh[y:y+h, x:x+w]
            roi = cv2.copyMakeBorder(roi, 4,4,4,4, cv2.BORDER_CONSTANT, value=0)
            chars.append((x, roi))
        chars.sort(key=lambda t: t[0])
        return [c[1] for c in chars]

    def _ocr_basic(self, thresh) -> str:
        text = pytesseract.image_to_string(thresh, config=self.base_config, lang=self.lang)
        return text

    def _ocr_basic_multi(self, thresh) -> str:
        # probar varios psm y escoger mejor por score limpiado
        psm_list = [7, 8, 13]
        best_text = ''
        best_score = -1
        for p in psm_list:
            cfg = f'{self.base_config} --psm {p}'
            t = pytesseract.image_to_string(thresh, config=cfg, lang=self.lang)
            c = self._clean(t)
            s = self._score_text(c)
            if s > best_score:
                best_score = s
                best_text = t
        return best_text

    def _ocr_segmented(self, thresh) -> str:
        chars = self._segment_characters(thresh)
        if not chars:
            return ''
        results = []
        for cimg in chars:
            t = pytesseract.image_to_string(cimg, config='--psm 10 --oem 3', lang=self.lang)
            t = t.strip()
            if t:
                results.append(t)
        return ''.join(results)

    @staticmethod
    def _clean(text: str) -> str:
        return text.strip().replace('\n', '').replace(' ', '').upper()

    @staticmethod
    def _score_text(text: str) -> int:
        # Heurística: priorizar longitud y proporción alfanumérica
        if not text:
            return 0
        alnum = sum(ch.isalnum() for ch in text)
        return alnum * 2 + len(text)

    def _normalize_candidate(self, text: str) -> Optional[str]:
        if not text:
            return None
        # Mantener solo alfanuméricos
        clean = ''.join(ch for ch in text.upper() if ch.isalnum())
        if len(clean) < 6:
            return None
        # Sliding window para localizar patrón 3 letras + 3 dígitos dentro de cadena ruidosa
        amb_digit_to_letter = {'0':'O','1':'I','2':'Z','5':'S','6':'G','8':'B','9':'G'}
        amb_letter_to_digit = {'O':'0','Q':'0','I':'1','L':'1','Z':'2','S':'5','B':'8','G':'6'}
        def correct_pattern(seg: str) -> str:
            seg = list(seg)
            for i in range(3):  # primeras 3 deben ser letras
                if i < len(seg):
                    if seg[i].isdigit():
                        seg[i] = amb_digit_to_letter.get(seg[i], seg[i])
                    if not seg[i].isalpha():
                        return ''
            for i in range(3,6):  # últimas 3 dígitos
                if i < len(seg):
                    if seg[i].isalpha():
                        seg[i] = amb_letter_to_digit.get(seg[i], seg[i])
                    if not seg[i].isdigit():
                        return ''
            return ''.join(seg)
        best = None
        for i in range(0, len(clean) - 5):
            seg = clean[i:i+6]
            seg_corr = correct_pattern(seg)
            if seg_corr and PLATE_REGEX.match(seg_corr):
                best = seg_corr
                break
        if best:
            return best
        # Intentar con primeros 6 directamente
        first6 = clean[:6]
        seg_corr = correct_pattern(first6)
        if seg_corr and PLATE_REGEX.match(seg_corr):
            return seg_corr
        return None

    def _validate(self, text: Optional[str]) -> Tuple[Optional[str], bool]:
        if not text:
            return None, False
        norm = self._normalize_candidate(text)
        if norm:
            return norm, True
        # Si no se puede normalizar, aplicar strict directamente sobre original limpio
        clean = ''.join(ch for ch in text if ch.isalnum())
        if PLATE_REGEX.match(clean):
            return clean, True
        if self.strict_pattern:
            return None, False
        # modo laxo: devolver los primeros 6 alfanum si existen
        if len(clean) >= 6:
            candidate = clean[:6]
            return candidate, False
        return None, False

    def read_plate(self, plate_image) -> Tuple[Optional[str], Optional[float], Optional[bool]]:
        if plate_image is None or plate_image.size == 0:
            return None, None, None
        thresh = self._preprocess(plate_image)
        mode = self.mode
        def finalize(raw_text: str, score: int):
            txt, valid = self._validate(self._clean(raw_text))
            if not txt:
                return None, None, valid
            norm_conf = min(1.0, score / 50.0)
            return txt, norm_conf, valid
        # Estrategia escalonada: multi-psm básico -> si falla y modo permite, segmentado
        if mode in ('basic', 'auto'):
            raw_basic = self._ocr_basic_multi(thresh)
            txt, conf, valid = finalize(raw_basic, self._score_text(self._clean(raw_basic)))
            if txt or mode == 'basic':
                return txt, conf, valid
        if mode in ('segmented', 'auto'):
            raw_seg = self._ocr_segmented(thresh)
            return finalize(raw_seg, self._score_text(self._clean(raw_seg)))
        # fallback
        return None, None, False
