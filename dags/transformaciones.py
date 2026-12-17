"""Transformaciones de los datos de Open-Meteo previas a la carga.

Funciones sin dependencias de bases de datos ni de conexión a internet, lo que
permite probarlas con pytest (ver tests/test_transformaciones.py).
"""

from datetime import timedelta


def dia_a_procesar(fin_intervalo):
    """Devuelve el día (AAAA-MM-DD) que procesa una ejecución del DAG.

    Cada ejecución pide sólo su ventana de datos: el día completo que termina en
    data_interval_end. Ej.: la ejecución de las 00 h del 17/12 procesa el 16/12.
    """
    return (fin_intervalo - timedelta(days=1)).strftime("%Y-%m-%d")


def respuesta_a_filas(grupo, resultado, variables):
    """Convierte la respuesta de Open-Meteo en filas (una por volcán y hora).

    Cada fila tiene el formato [numero_volcan, hora, variable_1, variable_2, ...].
    La hora se conserva como texto, tal como la entrega la API (dato crudo).

    Con varias coordenadas, la API devuelve una lista con una respuesta por
    volcán, en el mismo orden de la consulta. Con una sola coordenada, devuelve
    un único objeto.
    """
    if isinstance(resultado, dict):
        resultado = [resultado]

    filas = []
    for volcan, datos_volcan in zip(grupo, resultado):
        # La respuesta contiene listas paralelas: una de horas y una por variable.
        horario = datos_volcan["hourly"]
        for i, hora in enumerate(horario["time"]):
            filas.append(
                [volcan["numero_volcan"], hora]
                + [horario[variable][i] for variable in variables]
            )
    return filas
