"""Tests de los checks de calidad (dags/calidad.py).

Se ejecutan desde la carpeta del repositorio con:
    python -m pytest

Cada test genera datos de ejemplo (sin conexión a internet ni a bases de
datos), introduce un problema de forma intencional y verifica que el check lo
detecte.
"""

from calidad import validar_filas

DIA = "2026-12-10"
CATALOGO = {1001, 1002}   # dos volcanes de ejemplo


def filas_correctas():
    """Genera 24 horas por cada volcán del catálogo, con valores dentro del rango esperado."""
    filas = []
    for numero in sorted(CATALOGO):
        for hora in range(24):
            filas.append([numero, f"{DIA} {hora:02d}:00", 1.5, 20.0, 0.1])
    return filas


def test_datos_correctos_no_dan_errores_ni_avisos():
    errores, avisos = validar_filas(filas_correctas(), DIA, CATALOGO)
    assert errores == []
    assert avisos == []


def test_sin_filas_es_error():
    errores, _ = validar_filas([], DIA, CATALOGO)
    assert any("Completitud" in e for e in errores)


def test_falta_una_hora_es_error():
    filas = filas_correctas()
    filas.pop()                      # se elimina la última hora
    errores, _ = validar_filas(filas, DIA, CATALOGO)
    assert any("Completitud" in e for e in errores)


def test_fila_repetida_es_error():
    filas = filas_correctas()
    filas.append(list(filas[0]))     # se duplica la primera fila
    errores, _ = validar_filas(filas, DIA, CATALOGO)
    assert any("Unicidad" in e for e in errores)


def test_volcan_fuera_del_catalogo_es_error():
    filas = filas_correctas()
    filas[0][0] = 9999               # número de volcán inexistente
    errores, _ = validar_filas(filas, DIA, CATALOGO)
    assert any("Integridad" in e for e in errores)


def test_hora_de_otro_dia_es_error():
    filas = filas_correctas()
    filas[0][1] = "2026-12-09 23:00"
    errores, _ = validar_filas(filas, DIA, CATALOGO)
    assert any("Validez" in e and "fuera del día" in e for e in errores)


def test_valor_negativo_es_error():
    filas = filas_correctas()
    filas[0][2] = -3.0               # SO2 negativo
    errores, _ = validar_filas(filas, DIA, CATALOGO)
    assert any("negativos de sulphur_dioxide" in e for e in errores)


def test_valor_vacio_es_aviso_y_no_error():
    filas = filas_correctas()
    filas[0][4] = None               # AOD vacío
    errores, avisos = validar_filas(filas, DIA, CATALOGO)
    assert errores == []
    assert any("vacíos de aerosol_optical_depth" in a for a in avisos)


def test_polvo_extremo_es_aviso_y_no_error():
    filas = filas_correctas()
    filas[0][3] = 1049.0             # valor registrado en El Misti el 09/12/2026
    errores, avisos = validar_filas(filas, DIA, CATALOGO)
    assert errores == []
    assert any("polvo" in a for a in avisos)
