"""DAG mínimo: calidad del aire sobre volcanes (Open-Meteo -> Redshift).

Una vez por día:
  1. crear_tabla ... se crea la tabla en Redshift si todavía no existe
  2. extraer ....... se solicitan a Open-Meteo los datos horarios del día anterior
                     para cada volcán de la lista
  3. cargar ........ se borra lo que hubiera de ese día y vuelve a insertar
                     (para evitar duplicar filas)

Los datos son de un modelo de calidad del aire (CAMS - Copernicus Atmosphere Monitoring Service), no mediciones de ceniza volcánica.
"""

import os
from datetime import datetime, timedelta

import psycopg2
import requests
from psycopg2 import sql
from psycopg2.extras import execute_values

from airflow.sdk import dag, get_current_context, task

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------

# Versión mínima: datos de pocos volcanes insertados a mano en el código.
# El proyecto trabajará sobre una base PostgreSQL auxiliar.
VOLCANES = [
    {"nombre": "Copahue", "lat": -37.856, "lon": -71.183},
    {"nombre": "Villarrica", "lat": -39.420, "lon": -71.930},
    {"nombre": "Puyehue-Cordón Caulle", "lat": -40.590, "lon": -72.117},
]

# Variables que pedimos a la Air Quality API de Open-Meteo:
# dióxido de azufre - SO2, polvo en suspensión, espesor óptico de aerosoles - AOD
VARIABLES = ["sulphur_dioxide", "dust", "aerosol_optical_depth"]

URL_AIR_QUALITY = "https://air-quality-api.open-meteo.com/v1/air-quality"

TABLA = "volcano_air_quality_hourly"


def conectar_redshift():
    """Abre una conexión a Redshift con las variables del archivo .env."""
    return psycopg2.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ.get("REDSHIFT_PORT", "5439")),
        dbname=os.environ["REDSHIFT_DB"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
        connect_timeout=15,
    )


def nombre_tabla():
    """Devuelve "schema"."tabla" bien escrito (el schema empieza con un número)."""
    return sql.Identifier(os.environ["REDSHIFT_SCHEMA"], TABLA)


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------


@dag(
    dag_id="volcano_air_quality",
    schedule="@daily",                 # una vez por día, a medianoche
    start_date=datetime(2026, 12, 1),
    catchup=False,                     # no recuperar días anteriores al activarlo
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["volcanes", "open-meteo"],
)
def volcano_air_quality():

    @task
    def crear_tabla():
        consulta = sql.SQL(
            """
            CREATE TABLE IF NOT EXISTS {tabla} (
                volcan                 VARCHAR(100),
                fecha_hora_utc         TIMESTAMP,
                sulphur_dioxide        FLOAT,  -- SO2, µg/m³
                dust                   FLOAT,  -- polvo, µg/m³
                aerosol_optical_depth  FLOAT,  -- sin unidad
                cargado_en             TIMESTAMP DEFAULT GETDATE()
            );
            """
        ).format(tabla=nombre_tabla())

        conn = conectar_redshift()
        with conn, conn.cursor() as cur:   # "with conn" hace el COMMIT al final
            cur.execute(consulta)
        conn.close()

    @task
    def extraer():
        # Día a procesar: el día anterior a la fecha de la ejecución
        contexto = get_current_context()
        fecha_ejecucion = contexto.get("logical_date") or datetime.now()
        dia = (fecha_ejecucion - timedelta(days=1)).strftime("%Y-%m-%d")
        print(f"Procesando el día {dia}")

        filas = []
        for volcan in VOLCANES:
            parametros = {
                "latitude": volcan["lat"],
                "longitude": volcan["lon"],
                "hourly": ",".join(VARIABLES),
                "start_date": dia,
                "end_date": dia,
                "timezone": "UTC",
            }
            respuesta = requests.get(URL_AIR_QUALITY, params=parametros, timeout=30)
            respuesta.raise_for_status()      # si la API falla, la tarea falla
            horario = respuesta.json()["hourly"]

            # La API devuelve listas paralelas: una de horas y una por variable
            # (las horas vienen como "2026-12-08T13:00": cambiamos la T por un espacio)
            for i, hora in enumerate(horario["time"]):
                filas.append(
                    [volcan["nombre"], hora.replace("T", " ")]
                    + [horario[variable][i] for variable in VARIABLES]
                )
            print(f"{volcan['nombre']}: {len(horario['time'])} horas")

        return {"dia": dia, "filas": filas}

    @task
    def cargar(datos):
        dia = datos["dia"]
        filas = datos["filas"]
        nombres = [v["nombre"] for v in VOLCANES]

        borrar = sql.SQL(
            "DELETE FROM {tabla} WHERE TRUNC(fecha_hora_utc) = %s AND volcan IN %s;"
        ).format(tabla=nombre_tabla())

        insertar = sql.SQL(
            "INSERT INTO {tabla} (volcan, fecha_hora_utc, sulphur_dioxide, dust, "
            "aerosol_optical_depth) VALUES %s;"
        ).format(tabla=nombre_tabla())

        conn = conectar_redshift()
        with conn, conn.cursor() as cur:
            cur.execute(borrar, (dia, tuple(nombres)))
            execute_values(cur, insertar.as_string(cur), filas)
        conn.close()
        print(f"Cargadas {len(filas)} filas del día {dia}")

    # Orden de las tareas: crear_tabla -> extraer -> cargar
    datos = extraer()
    crear_tabla() >> datos
    cargar(datos)


volcano_air_quality()
