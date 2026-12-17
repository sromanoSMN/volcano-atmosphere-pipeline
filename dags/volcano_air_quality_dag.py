"""DAG de calidad del aire sobre los volcanes del VAAC Buenos Aires.

Integra el catálogo de volcanes (base PostgreSQL auxiliar) con los datos del
modelo CAMS (Copernicus Atmosphere Monitoring Service) que publica Open-Meteo,
y los almacena en Redshift.

El proyecto sigue un enfoque ELT: el dato crudo se guarda primero en un
archivo Parquet (staging), se carga en Redshift y luego se transforma con SQL
dentro de Redshift. Las capas de Redshift se identifican por el prefijo de
cada tabla:

  - stg_: datos crudos, tal como los entrega Open-Meteo
    (stg_calidad_aire_horaria).
  - dim_ y fact_: datos validados, organizados en un esquema estrella
    (dim_volcan y fact_calidad_aire_horaria).
  - mart_: resumen diario por volcán, preparado para su consulta
    (mart_volcan_diario).

Tareas, en el orden en que se ejecutan cada día:

  1- actualizar_catalogo: carga o actualiza la lista de volcanes
     (data/volcanes_vaac_buenos_aires.csv) en la tabla "volcanes" de la base
     auxiliar.
  2- leer_catalogo: obtiene de esa base los volcanes a procesar.
  3- crear_tablas: crea en Redshift las tablas de las tres capas, si no existen.
  4- cargar_dim_volcan: copia el catálogo completo a dim_volcan.
  5- extraer: solicita a Open-Meteo los datos horarios de la ventana de la
     ejecución (el día que termina en data_interval_end) para todos los
     volcanes, por grupos.
  6- guardar_parquet: guarda los datos crudos del día en un archivo Parquet
     (data/staging/), que funciona como área de staging.
  7- cargar_stg: lee el archivo Parquet y carga los datos crudos, sin
     modificaciones, en stg_.
  8- validar: aplica los checks de calidad (ver dags/calidad.py). Ante un
     error, la tarea falla y no se continúa con la carga.
  9- cargar_hechos: transforma con SQL el día de stg_ a fact_ (conversión de
     la hora de texto a fecha y hora).
  10- cargar_mart: calcula con SQL el resumen diario por volcán en
      mart_volcan_diario.

Cada carga elimina primero los datos del día y luego los vuelve a insertar, y
el archivo Parquet del día se sobrescribe. De este modo, volver a ejecutar un
día no genera filas duplicadas (carga idempotente).

Los datos provienen de un modelo de calidad del aire y no constituyen
mediciones de ceniza volcánica.
"""

import csv
import os
from datetime import datetime, timedelta

import psycopg2
import requests
from psycopg2 import sql
from psycopg2.extras import execute_values

from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, get_current_context, task
from calidad import validar_filas
from transformaciones import dia_a_procesar, respuesta_a_filas

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------

# Volcanes vigilados por el VAAC Buenos Aires (fuente: Smithsonian GVP, planilla
# provista por el SMN). La carpeta data/ del repositorio se monta en los
# contenedores como /opt/airflow/data.
ARCHIVO_CATALOGO = "/opt/airflow/data/volcanes_vaac_buenos_aires.csv"

# Variables solicitadas a la Air Quality API de Open-Meteo: dióxido de azufre
# (SO2), polvo en suspensión y espesor óptico de aerosoles (AOD).
VARIABLES = ["sulphur_dioxide", "dust", "aerosol_optical_depth"]

URL_AIR_QUALITY = "https://air-quality-api.open-meteo.com/v1/air-quality"

# Área de staging: un archivo Parquet por día con los datos crudos. La carpeta
# data/ del repositorio se monta en los contenedores como /opt/airflow/data.
CARPETA_STAGING = "/opt/airflow/data/staging"
COLUMNAS_CRUDAS = ["numero_volcan", "fecha_hora_utc"] + VARIABLES

# Cantidad de volcanes por consulta a Open-Meteo. La API admite varias
# coordenadas separadas por coma, lo que reduce la cantidad de llamadas.
VOLCANES_POR_CONSULTA = 50

TABLA_STG = "stg_calidad_aire_horaria"
TABLA_DIM = "dim_volcan"
TABLA_HECHOS = "fact_calidad_aire_horaria"
TABLA_MART = "mart_volcan_diario"


# ---------------------------------------------------------------------------
# Conexiones
# ---------------------------------------------------------------------------


def conectar_catalogo():
    """Abre una conexión con la base PostgreSQL auxiliar (servicio catalogo-db)."""
    return psycopg2.connect(
        host=os.environ["CATALOGO_HOST"],
        port=int(os.environ.get("CATALOGO_PORT", "5432")),
        dbname=os.environ["CATALOGO_DB"],
        user=os.environ["CATALOGO_USER"],
        password=os.environ["CATALOGO_PASSWORD"],
        connect_timeout=15,
    )


def conectar_redshift():
    """Abre una conexión con Redshift a partir de las variables del archivo .env."""
    return psycopg2.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ.get("REDSHIFT_PORT", "5439")),
        dbname=os.environ["REDSHIFT_DB"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
        connect_timeout=15,
    )


def tabla_redshift(nombre):
    """Devuelve el nombre completo "schema"."tabla".

    Se utilizan comillas porque el nombre del schema comienza con un número.
    """
    return sql.Identifier(os.environ["REDSHIFT_SCHEMA"], nombre)


def vacio_a_none(valor):
    """Convierte las celdas vacías del CSV ("") en NULL para la base de datos."""
    return valor if valor != "" else None


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------


@dag(
    dag_id="volcano_air_quality",
    schedule="@daily",                 # ejecución diaria, a medianoche
    start_date=datetime(2026, 12, 1),
    catchup=True,                      # completa los días pendientes (ej. si la PC estuvo apagada)
    max_active_runs=1,                 # un día por vez, en orden cronológico
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["volcanes", "open-meteo"],
)
def volcano_air_quality():

    @task
    def actualizar_catalogo():
        crear = """
            CREATE TABLE IF NOT EXISTS volcanes (
                numero_volcan     INTEGER PRIMARY KEY,  -- código del Smithsonian GVP
                nombre            VARCHAR(100) NOT NULL,
                latitud           DOUBLE PRECISION NOT NULL,
                longitud          DOUBLE PRECISION NOT NULL,
                pais              VARCHAR(100),
                altura_nivel_mar  INTEGER,              -- altura del cráter, en metros
                vaac              VARCHAR(50),
                nivel_alerta      VARCHAR(30),          -- a completar en una etapa posterior
                estado            VARCHAR(50)           -- a completar en una etapa posterior
            );
        """

        # Si el volcán ya existe, se actualizan sus datos fijos. Los campos nivel_alerta
        # y estado no se modifican, ya que pueden haberse completado manualmente en la base.
        insertar_o_actualizar = """
            INSERT INTO volcanes (numero_volcan, nombre, latitud, longitud, pais,
                                  altura_nivel_mar, vaac, nivel_alerta, estado)
            VALUES %s
            ON CONFLICT (numero_volcan) DO UPDATE SET
                nombre           = EXCLUDED.nombre,
                latitud          = EXCLUDED.latitud,
                longitud         = EXCLUDED.longitud,
                pais             = EXCLUDED.pais,
                altura_nivel_mar = EXCLUDED.altura_nivel_mar,
                vaac             = EXCLUDED.vaac;
        """

        with open(ARCHIVO_CATALOGO, encoding="utf-8") as archivo:
            filas = [
                (
                    int(v["numero_volcan"]),
                    v["nombre"].strip(),
                    float(v["latitud"]),
                    float(v["longitud"]),
                    vacio_a_none(v["pais"]),
                    int(v["altura_nivel_mar"]),
                    vacio_a_none(v["vaac"]),
                    vacio_a_none(v["nivel_alerta"]),
                    vacio_a_none(v["estado"]),
                )
                for v in csv.DictReader(archivo)
            ]

        conn = conectar_catalogo()
        with conn, conn.cursor() as cur:   # "with conn" confirma la transacción (COMMIT) al finalizar
            cur.execute(crear)
            execute_values(cur, insertar_o_actualizar, filas)
        conn.close()
        print(f"Catálogo actualizado: {len(filas)} volcanes del archivo")

    @task
    def leer_catalogo():
        conn = conectar_catalogo()
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT numero_volcan, nombre, latitud, longitud, pais,
                       altura_nivel_mar, vaac, nivel_alerta, estado
                FROM volcanes
                ORDER BY numero_volcan;
                """
            )
            columnas = [c[0] for c in cur.description]
            volcanes = [dict(zip(columnas, fila)) for fila in cur.fetchall()]
        conn.close()
        print(f"Volcanes a procesar: {len(volcanes)}")
        return volcanes

    @task
    def crear_tablas():
        crear_dim = sql.SQL(
            """
            CREATE TABLE IF NOT EXISTS {tabla} (
                numero_volcan     INTEGER,
                nombre            VARCHAR(100),
                latitud           FLOAT,
                longitud          FLOAT,
                pais              VARCHAR(100),
                altura_nivel_mar  INTEGER,   -- altura del cráter, en metros
                vaac              VARCHAR(50),
                nivel_alerta      VARCHAR(30),
                estado            VARCHAR(50),
                PRIMARY KEY (numero_volcan)
            );
            """
        ).format(tabla=tabla_redshift(TABLA_DIM))

        crear_hechos = sql.SQL(
            """
            CREATE TABLE IF NOT EXISTS {tabla} (
                numero_volcan          INTEGER,    -- relación con dim_volcan
                fecha_hora_utc         TIMESTAMP,
                sulphur_dioxide        FLOAT,      -- SO2, µg/m³
                dust                   FLOAT,      -- polvo, µg/m³
                aerosol_optical_depth  FLOAT,      -- sin unidad
                cargado_en             TIMESTAMP DEFAULT GETDATE()
            );
            """
        ).format(tabla=tabla_redshift(TABLA_HECHOS))

        # Capa cruda: datos tal como los entrega Open-Meteo. La hora se conserva como
        # texto ("2026-12-08T13:00"), en el mismo formato de la respuesta de la API.
        crear_stg = sql.SQL(
            """
            CREATE TABLE IF NOT EXISTS {tabla} (
                dia                    DATE,         -- día procesado
                numero_volcan          INTEGER,
                fecha_hora_utc         VARCHAR(20),  -- texto, en el formato original de la API
                sulphur_dioxide        FLOAT,
                dust                   FLOAT,
                aerosol_optical_depth  FLOAT,
                cargado_en             TIMESTAMP DEFAULT GETDATE()
            );
            """
        ).format(tabla=tabla_redshift(TABLA_STG))

        # Data mart: resumen diario por volcán. Incluye nombre y país para que pueda
        # consultarse sin necesidad de un JOIN.
        crear_mart = sql.SQL(
            """
            CREATE TABLE IF NOT EXISTS {tabla} (
                dia            DATE,
                numero_volcan  INTEGER,
                nombre         VARCHAR(100),
                pais           VARCHAR(100),
                so2_max        FLOAT,       -- µg/m³
                so2_prom       FLOAT,       -- µg/m³
                hora_so2_max   TIMESTAMP,   -- primera hora (UTC) con el SO2 máximo
                polvo_max      FLOAT,       -- µg/m³
                polvo_prom     FLOAT,       -- µg/m³
                aod_max        FLOAT,       -- sin unidad
                cargado_en     TIMESTAMP DEFAULT GETDATE()
            );
            """
        ).format(tabla=tabla_redshift(TABLA_MART))

        conn = conectar_redshift()
        with conn, conn.cursor() as cur:
            cur.execute(crear_stg)
            cur.execute(crear_dim)
            cur.execute(crear_hechos)
            cur.execute(crear_mart)
        conn.close()

    @task
    def cargar_dim_volcan(volcanes):
        # La dimensión tiene 143 filas, por lo que se reemplaza completa en cada ejecución.
        borrar = sql.SQL("DELETE FROM {tabla};").format(tabla=tabla_redshift(TABLA_DIM))
        insertar = sql.SQL(
            "INSERT INTO {tabla} (numero_volcan, nombre, latitud, longitud, pais, "
            "altura_nivel_mar, vaac, nivel_alerta, estado) VALUES %s;"
        ).format(tabla=tabla_redshift(TABLA_DIM))

        filas = [
            (v["numero_volcan"], v["nombre"], v["latitud"], v["longitud"], v["pais"],
             v["altura_nivel_mar"], v["vaac"], v["nivel_alerta"], v["estado"])
            for v in volcanes
        ]

        conn = conectar_redshift()
        with conn, conn.cursor() as cur:
            cur.execute(borrar)
            execute_values(cur, insertar.as_string(cur), filas, page_size=1000)
        conn.close()
        print(f"dim_volcan: {len(filas)} volcanes")

    @task
    def extraer(volcanes):
        # Extracción incremental: cada ejecución pide sólo su ventana, el día
        # completo que termina en data_interval_end (ver dags/transformaciones.py).
        contexto = get_current_context()
        # En una ejecución manual sin fecha se toma el momento actual.
        fin_intervalo = contexto.get("data_interval_end") or datetime.now()
        dia = dia_a_procesar(fin_intervalo)
        print(f"Procesando el día {dia} para {len(volcanes)} volcanes")

        filas = []
        # La consulta se realiza por grupos de VOLCANES_POR_CONSULTA volcanes.
        for inicio in range(0, len(volcanes), VOLCANES_POR_CONSULTA):
            grupo = volcanes[inicio:inicio + VOLCANES_POR_CONSULTA]
            parametros = {
                "latitude": ",".join(str(v["latitud"]) for v in grupo),
                "longitude": ",".join(str(v["longitud"]) for v in grupo),
                "hourly": ",".join(VARIABLES),
                "start_date": dia,
                "end_date": dia,
                "timezone": "UTC",
            }
            respuesta = requests.get(URL_AIR_QUALITY, params=parametros, timeout=60)
            respuesta.raise_for_status()      # ante un error de la API, la tarea falla
            resultado = respuesta.json()

            # Una fila por volcán y hora; la hora se conserva como texto (dato crudo)
            filas += respuesta_a_filas(grupo, resultado, VARIABLES)
            print(f"Volcanes {inicio + 1} a {inicio + len(grupo)}: OK")

        print(f"Total: {len(filas)} filas")
        return {"dia": dia, "filas": filas}

    @task
    def guardar_parquet(datos):
        # Staging: los datos crudos del día se guardan en un archivo Parquet. Si el
        # día se vuelve a ejecutar, el archivo se sobrescribe (idempotente).
        import pandas as pd

        dia = datos["dia"]
        os.makedirs(CARPETA_STAGING, exist_ok=True)
        archivo = os.path.join(CARPETA_STAGING, f"calidad_aire_{dia}.parquet")

        tabla = pd.DataFrame(datos["filas"], columns=COLUMNAS_CRUDAS)
        tabla.to_parquet(archivo, index=False)
        print(f"Staging: {len(tabla)} filas guardadas en {archivo}")
        return {"dia": dia, "archivo": archivo}

    @task
    def cargar_stg(staging):
        # Capa cruda: los datos del archivo Parquet se cargan en stg_, sin validación
        # ni transformación.
        import pandas as pd

        dia = staging["dia"]
        tabla = pd.read_parquet(staging["archivo"])
        # Los valores vacíos (NaN en pandas) se cargan como NULL
        tabla = tabla.astype(object).where(tabla.notna(), None)
        filas = [[dia] + fila for fila in tabla.values.tolist()]

        borrar = sql.SQL("DELETE FROM {tabla} WHERE dia = %s;").format(
            tabla=tabla_redshift(TABLA_STG)
        )
        insertar = sql.SQL(
            "INSERT INTO {tabla} (dia, numero_volcan, fecha_hora_utc, sulphur_dioxide, "
            "dust, aerosol_optical_depth) VALUES %s;"
        ).format(tabla=tabla_redshift(TABLA_STG))

        conn = conectar_redshift()
        with conn, conn.cursor() as cur:
            cur.execute(borrar, (dia,))
            execute_values(cur, insertar.as_string(cur), filas, page_size=1000)
        conn.close()
        print(f"{TABLA_STG}: {len(filas)} filas crudas del día {dia}")

    @task
    def validar(datos, volcanes):
        numeros_catalogo = {v["numero_volcan"] for v in volcanes}
        errores, avisos = validar_filas(datos["filas"], datos["dia"], numeros_catalogo)

        for aviso in avisos:
            print(f"AVISO - {aviso}")
        for error in errores:
            print(f"ERROR - {error}")

        if errores:
            # La tarea falla sin reintentos, ya que un nuevo intento no corrige datos
            # erróneos. Los datos crudos permanecen en stg_ para su revisión.
            raise AirflowFailException(
                f"{len(errores)} checks de calidad con error: no se cargan los datos"
            )

        print(f"Checks de calidad OK ({len(avisos)} avisos): {len(datos['filas'])} filas")
        return datos["dia"]

    @task
    def cargar_hechos(dia):
        # Transformación con SQL dentro de Redshift (etapa T del enfoque ELT): los
        # datos del día pasan de stg_ a fact_ y la hora se convierte de texto a fecha
        # y hora.
        borrar = sql.SQL(
            "DELETE FROM {hechos} WHERE TRUNC(fecha_hora_utc) = %s;"
        ).format(hechos=tabla_redshift(TABLA_HECHOS))

        insertar = sql.SQL(
            """
            INSERT INTO {hechos} (numero_volcan, fecha_hora_utc, sulphur_dioxide,
                                  dust, aerosol_optical_depth)
            SELECT numero_volcan,
                   CAST(REPLACE(fecha_hora_utc, 'T', ' ') AS TIMESTAMP),
                   sulphur_dioxide,
                   dust,
                   aerosol_optical_depth
            FROM {stg}
            WHERE dia = %s;
            """
        ).format(hechos=tabla_redshift(TABLA_HECHOS), stg=tabla_redshift(TABLA_STG))

        conn = conectar_redshift()
        with conn, conn.cursor() as cur:
            cur.execute(borrar, (dia,))
            cur.execute(insertar, (dia,))
            cantidad = cur.rowcount
        conn.close()
        print(f"{TABLA_HECHOS}: {cantidad} filas del día {dia}")
        return dia

    @task
    def cargar_mart(dia):
        # Resumen diario por volcán, calculado con SQL a partir de fact_ y dim_.
        borrar = sql.SQL("DELETE FROM {mart} WHERE dia = %s;").format(
            mart=tabla_redshift(TABLA_MART)
        )

        insertar = sql.SQL(
            """
            INSERT INTO {mart} (dia, numero_volcan, nombre, pais, so2_max, so2_prom,
                                hora_so2_max, polvo_max, polvo_prom, aod_max)
            WITH datos_dia AS (           -- las 24 horas del día
                SELECT *
                FROM {hechos}
                WHERE TRUNC(fecha_hora_utc) = %s
            ),
            resumen AS (                  -- máximos y promedios por volcán
                SELECT numero_volcan,
                       MAX(sulphur_dioxide)        AS so2_max,
                       AVG(sulphur_dioxide)        AS so2_prom,
                       MAX(dust)                   AS polvo_max,
                       AVG(dust)                   AS polvo_prom,
                       MAX(aerosol_optical_depth)  AS aod_max
                FROM datos_dia
                GROUP BY numero_volcan
            ),
            hora_max AS (                 -- primera hora en que el SO2 alcanzó el máximo
                SELECT d.numero_volcan,
                       MIN(d.fecha_hora_utc) AS hora_so2_max
                FROM datos_dia d
                JOIN resumen r ON r.numero_volcan = d.numero_volcan
                WHERE d.sulphur_dioxide = r.so2_max
                GROUP BY d.numero_volcan
            )
            SELECT CAST(%s AS DATE), r.numero_volcan, v.nombre, v.pais,
                   r.so2_max, r.so2_prom, h.hora_so2_max,
                   r.polvo_max, r.polvo_prom, r.aod_max
            FROM resumen r
            JOIN {dim} v ON v.numero_volcan = r.numero_volcan
            LEFT JOIN hora_max h ON h.numero_volcan = r.numero_volcan;
            """
        ).format(
            mart=tabla_redshift(TABLA_MART),
            hechos=tabla_redshift(TABLA_HECHOS),
            dim=tabla_redshift(TABLA_DIM),
        )

        conn = conectar_redshift()
        with conn, conn.cursor() as cur:
            cur.execute(borrar, (dia,))
            cur.execute(insertar, (dia, dia))
            cantidad = cur.rowcount
        conn.close()
        print(f"{TABLA_MART}: {cantidad} volcanes resumidos del día {dia}")

    # Dependencias entre tareas
    catalogo_listo = actualizar_catalogo()
    volcanes = leer_catalogo()
    tablas_listas = crear_tablas()
    catalogo_listo >> volcanes

    dimension = cargar_dim_volcan(volcanes)
    tablas_listas >> dimension

    datos = extraer(volcanes)
    staging = guardar_parquet(datos)
    stg = cargar_stg(staging)
    tablas_listas >> stg

    dia_validado = validar(datos, volcanes)
    stg >> dia_validado                # la validación se realiza después de guardar el dato crudo

    dia_en_hechos = cargar_hechos(dia_validado)
    mart = cargar_mart(dia_en_hechos)
    dimension >> mart                  # el mart toma nombre y país de dim_volcan


volcano_air_quality()
