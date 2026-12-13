"""Checks de calidad de los datos horarios de Open-Meteo.

Se ejecutan ANTES de cargar los datos en Redshift (tarea "validar" del DAG).
Siguen las 4 dimensiones de calidad vistas en clase:

  - Completitud .. que no falte nada (24 horas por volcán, sin valores vacíos)
  - Unicidad ..... que no haya filas repetidas (mismo volcán y misma hora)
  - Validez ...... que los valores tengan sentido (hora del día pedido, sin negativos)
  - Integridad ... que cada volcán de los datos exista en el catálogo

Cada problema tiene una severidad:
  - ERROR: la tarea falla y los datos NO se cargan
  - AVISO: se muestra en el log, pero los datos se cargan igual

Este archivo no usa bases de datos ni internet: por eso se puede probar con pytest
(ver tests/test_calidad.py).
"""

from collections import Counter

# Cada fila tiene este orden: numero_volcan, hora, SO2, polvo, AOD
VARIABLES = ["sulphur_dioxide", "dust", "aerosol_optical_depth"]

HORAS_POR_DIA = 24

# Polvo por encima de este valor (µg/m³) se avisa como valor extremo.
# Ej.: El Misti / Cerro Nicholson (desierto costero de Perú) llegó a 1049 el 09/12.
UMBRAL_POLVO_ALTO = 1000

# Cuántos ejemplos mostrar por problema (para no llenar el log)
MAX_EJEMPLOS = 5


def ejemplos(lista):
    """Devuelve los primeros ejemplos de una lista como texto."""
    texto = ", ".join(str(x) for x in lista[:MAX_EJEMPLOS])
    if len(lista) > MAX_EJEMPLOS:
        texto += f" (y {len(lista) - MAX_EJEMPLOS} más)"
    return texto


def validar_filas(filas, dia, numeros_catalogo):
    """Revisa las filas de un día.

    filas ............ lista de [numero_volcan, "AAAA-MM-DD HH:MM", so2, polvo, aod]
    dia .............. día procesado, "AAAA-MM-DD"
    numeros_catalogo . conjunto con los numero_volcan del catálogo

    Devuelve dos listas de textos: (errores, avisos).
    """
    errores = []
    avisos = []

    # --- Completitud: tiene que haber datos ---------------------------------
    if not filas:
        errores.append(f"Completitud: no llegó ninguna fila para el día {dia}")
        return errores, avisos

    # --- Unicidad: un solo registro por volcán y hora -----------------------
    claves = Counter((fila[0], fila[1]) for fila in filas)
    repetidas = [clave for clave, veces in claves.items() if veces > 1]
    if repetidas:
        errores.append(
            f"Unicidad: {len(repetidas)} combinaciones volcán-hora repetidas: "
            + ejemplos(repetidas)
        )

    # --- Integridad: cada volcán tiene que estar en el catálogo -------------
    desconocidos = sorted({fila[0] for fila in filas} - set(numeros_catalogo))
    if desconocidos:
        errores.append(
            f"Integridad: {len(desconocidos)} volcanes no están en el catálogo: "
            + ejemplos(desconocidos)
        )

    # --- Completitud: 24 horas por cada volcán del catálogo -----------------
    horas_por_volcan = Counter(fila[0] for fila in filas)
    incompletos = sorted(
        (numero, horas_por_volcan.get(numero, 0))
        for numero in numeros_catalogo
        if horas_por_volcan.get(numero, 0) != HORAS_POR_DIA
    )
    if incompletos:
        errores.append(
            f"Completitud: {len(incompletos)} volcanes no tienen {HORAS_POR_DIA} horas "
            "(volcán, horas): " + ejemplos(incompletos)
        )

    # --- Validez: todas las horas son del día pedido ------------------------
    otro_dia = [fila[1] for fila in filas if not str(fila[1]).startswith(dia)]
    if otro_dia:
        errores.append(
            f"Validez: {len(otro_dia)} filas con horas fuera del día {dia}: "
            + ejemplos(otro_dia)
        )

    # --- Revisión de cada variable ------------------------------------------
    for posicion, variable in enumerate(VARIABLES, start=2):
        valores = [(fila[0], fila[posicion]) for fila in filas]

        # Completitud: valores vacíos (aviso: puede pasar en el modelo)
        vacios = [numero for numero, valor in valores if valor is None]
        if vacios:
            avisos.append(
                f"Completitud: {len(vacios)} valores vacíos de {variable} "
                "(volcanes): " + ejemplos(sorted(set(vacios)))
            )

        # Validez: no puede haber concentraciones negativas
        negativos = [(n, v) for n, v in valores if v is not None and v < 0]
        if negativos:
            errores.append(
                f"Validez: {len(negativos)} valores negativos de {variable} "
                "(volcán, valor): " + ejemplos(negativos)
            )

    # Validez: polvo extremo (aviso: puede ser real, pero conviene mirarlo)
    polvo_alto = sorted(
        {(fila[0], fila[3]) for fila in filas
         if fila[3] is not None and fila[3] > UMBRAL_POLVO_ALTO},
        key=lambda x: -x[1],
    )
    if polvo_alto:
        avisos.append(
            f"Validez: {len(polvo_alto)} valores de polvo mayores a "
            f"{UMBRAL_POLVO_ALTO} µg/m³ (volcán, valor): " + ejemplos(polvo_alto)
        )

    return errores, avisos
