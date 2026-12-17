"""Tests de las transformaciones de los datos de Open-Meteo (dags/transformaciones.py).

Se ejecutan desde la carpeta del repositorio con:
    python -m pytest

Utilizan respuestas de ejemplo con el mismo formato que devuelve la API, sin
conexión a internet.
"""

from datetime import datetime

from transformaciones import dia_a_procesar, respuesta_a_filas

VARIABLES = ["sulphur_dioxide", "dust", "aerosol_optical_depth"]


def respuesta_ejemplo(so2):
    """Respuesta de Open-Meteo para un volcán, con 2 horas de datos."""
    return {
        "hourly": {
            "time": ["2026-12-16T00:00", "2026-12-16T01:00"],
            "sulphur_dioxide": [so2, so2 + 1],
            "dust": [10.0, None],
            "aerosol_optical_depth": [0.1, 0.2],
        }
    }


def test_dia_a_procesar_es_el_dia_anterior_al_fin_del_intervalo():
    assert dia_a_procesar(datetime(2026, 12, 17, 0, 0)) == "2026-12-16"


def test_dia_a_procesar_cambio_de_mes():
    assert dia_a_procesar(datetime(2026, 12, 1, 0, 0)) == "2026-11-30"


def test_varios_volcanes_generan_una_fila_por_volcan_y_hora():
    grupo = [{"numero_volcan": 354020}, {"numero_volcan": 354006}]
    resultado = [respuesta_ejemplo(5.0), respuesta_ejemplo(8.0)]

    filas = respuesta_a_filas(grupo, resultado, VARIABLES)

    assert len(filas) == 4                      # 2 volcanes x 2 horas
    assert filas[0] == [354020, "2026-12-16T00:00", 5.0, 10.0, 0.1]
    assert filas[3] == [354006, "2026-12-16T01:00", 9.0, None, 0.2]


def test_un_solo_volcan_la_api_devuelve_un_objeto_y_no_una_lista():
    grupo = [{"numero_volcan": 354020}]

    filas = respuesta_a_filas(grupo, respuesta_ejemplo(5.0), VARIABLES)

    assert len(filas) == 2
    assert all(fila[0] == 354020 for fila in filas)


def test_la_hora_se_conserva_como_texto():
    grupo = [{"numero_volcan": 354020}]

    filas = respuesta_a_filas(grupo, [respuesta_ejemplo(5.0)], VARIABLES)

    assert isinstance(filas[0][1], str)
