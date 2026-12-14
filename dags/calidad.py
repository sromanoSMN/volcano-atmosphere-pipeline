"""Checks de calidad de los datos horarios de Open-Meteo.

Se ejecutan antes de la carga en Redshift (tarea "validar" del DAG) y siguen
las cuatro dimensiones de calidad de datos vistas en la cursada:

  - Completitud: no faltan datos (24 horas por volcán, sin valores vacíos).
  - Unicidad: no existen filas repetidas (mismo volcán y misma hora).
  - Validez: los valores son coherentes (horas del día solicitado, sin
    valores negativos).
  - Integridad: cada volcán de los datos existe en el catálogo.

Cada problema tiene asignada una severidad:

  - ERROR: la tarea falla y los datos no se cargan.
  - AVISO: se registra en el log y los datos se cargan igualmente.

Este módulo no depende de bases de datos ni de conexión a internet, lo que
permite probarlo con pytest (ver tests/test_calidad.py).
"""

from collections import Counter

# Orden de los campos en cada fila: numero_volcan, hora, SO2, polvo, AOD
VARIABLES = ["sulphur_dioxide", "dust", "aerosol_optical_depth"]

HORAS_POR_DIA = 24

# Umbral de polvo (µg/m³) a partir del cual se emite un aviso por valor extremo.
# Ej.: El Misti / Cerro Nicholson (desierto costero de Perú) registró 1049 µg/m³
# el 09/12/2026.
UMBRAL_POLVO_ALTO = 1000

# Cantidad máxima de ejemplos por problema, para mantener el log legible
MAX_EJEMPLOS = 5


def ejemplos(lista):
    """Devuelve como texto los primeros elementos de una lista."""
    texto = ", ".join(str(x) for x in lista[:MAX_EJEMPLOS])
    if len(lista) > MAX_EJEMPLOS:
        texto += f" (y {len(lista) - MAX_EJEMPLOS} más)"
    return texto


def validar_filas(filas, dia, numeros_catalogo):
    """Valida las filas de un día.

    Parámetros:
      filas: lista de [numero_volcan, "AAAA-MM-DD HH:MM", so2, polvo, aod]
      dia: día procesado, en formato "AAAA-MM-DD"
      numeros_catalogo: conjunto con los numero_volcan del catálogo

    Devuelve dos listas de textos: (errores, avisos).
    """
    errores = []
    avisos = []

    # Completitud: existencia de datos
    if not filas:
        errores.append(f"Completitud: no llegó ninguna fila para el día {dia}")
        return errores, avisos

    # Unicidad: un único registro por volcán y hora
    claves = Counter((fila[0], fila[1]) for fila in filas)
    repetidas = [clave for clave, veces in claves.items() if veces > 1]
    if repetidas:
        errores.append(
            f"Unicidad: {len(repetidas)} combinaciones volcán-hora repetidas: "
            + ejemplos(repetidas)
        )

    # Integridad: cada volcán debe figurar en el catálogo
    desconocidos = sorted({fila[0] for fila in filas} - set(numeros_catalogo))
    if desconocidos:
        errores.append(
            f"Integridad: {len(desconocidos)} volcanes no están en el catálogo: "
            + ejemplos(desconocidos)
        )

    # Completitud: 24 horas por cada volcán del catálogo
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

    # Validez: todas las horas corresponden al día solicitado
    otro_dia = [fila[1] for fila in filas if not str(fila[1]).startswith(dia)]
    if otro_dia:
        errores.append(
            f"Validez: {len(otro_dia)} filas con horas fuera del día {dia}: "
            + ejemplos(otro_dia)
        )

    # Revisión de cada variable
    for posicion, variable in enumerate(VARIABLES, start=2):
        valores = [(fila[0], fila[posicion]) for fila in filas]

        # Completitud: valores vacíos (aviso, ya que pueden ocurrir en el modelo)
        vacios = [numero for numero, valor in valores if valor is None]
        if vacios:
            avisos.append(
                f"Completitud: {len(vacios)} valores vacíos de {variable} "
                "(volcanes): " + ejemplos(sorted(set(vacios)))
            )

        # Validez: no se admiten concentraciones negativas
        negativos = [(n, v) for n, v in valores if v is not None and v < 0]
        if negativos:
            errores.append(
                f"Validez: {len(negativos)} valores negativos de {variable} "
                "(volcán, valor): " + ejemplos(negativos)
            )

    # Validez: polvo extremo (aviso, ya que puede ser un valor real que requiere
    # revisión)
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
