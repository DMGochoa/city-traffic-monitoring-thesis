from __future__ import annotations

import string

import numpy as np

LETTERS = np.array(list(string.ascii_uppercase))


def generate_plate(rng: np.random.Generator, vtype: str = "car") -> str:
    """Genera placa sintética con formato colombiano.

    - Carros/camiones: 3 letras + 3 dígitos (ABC123)
    - Motos: 3 letras + 2 dígitos + 1 letra (ABC12D)
    """
    letters = "".join(rng.choice(LETTERS, size=3))
    if vtype == "motorcycle":
        digits = f"{int(rng.integers(0, 100)):02d}"
        last = str(rng.choice(LETTERS))
        return f"{letters}{digits}{last}"
    digits = f"{int(rng.integers(0, 1000)):03d}"
    return f"{letters}{digits}"
