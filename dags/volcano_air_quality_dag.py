"""DAG: calidad del aire sobre volcanes (catálogo PostgreSQL + Open-Meteo -> Redshift).

Sigue el enfoque ELT: primero se CARGA el dato crudo y después se TRANSFORMA
con SQL dentro de Redshift. Las capas se distinguen por el prefijo de cada tabla:

  stg_  (crudo) ...... stg_calidad_aire_horaria: lo que llega de Open-Meteo, tal cual
  dim_ / fact_ ....... dim_volcan y fact_calidad_aire_horaria: datos limpios y
                       validados (esquema estrella)
  mart_ (resumen) .... mart_volcan_diario: una fila por volcán y por día, lista
                       para consultar

Una vez por día:
  1. actualizar_catalogo ... carga/actualiza la lista de volcanes (data/volcanes_vaac_buenos_aires.csv)
                             en la base PostgreSQL auxiliar (tabla "volcanes")
  2. leer_catalogo ......... lee de esa base los volcanes a procesar
  3. crear_tablas .......... crea en Redshift las tablas de las 3 capas si no existen
  4. cargar_dim_volcan ..... copia el catálogo a dim_volcan (reemplaza todo)
  5. extraer ............... pide a Open-Meteo los datos horarios del día anterior
                             para todos los volcanes (de a grupos, no uno por uno)
  6. cargar_stg ............ guarda esos datos crudos, sin cambios, en stg_
  7. validar ............... checks de calidad de los datos (ver dags/calidad.py):
                             si hay errores la tarea falla y no se carga nada más
  8. cargar_hechos ......... con SQL, pasa el día de stg_ a fact_ (convierte la hora
                             de texto a fecha y hora)
  9. cargar_mart ........... con SQL, resume el día por volcán en mart_volcan_diario

Cada carga borra primero lo que hubiera de ese día y vuelve a insertar, así
re-ejecutar un día no duplica filas (carga idempotente).

Los datos son de un modelo de calidad del aire (CAMS - Copernicus Atmosphere
Monitoring Service), no mediciones de ceniza volcánica.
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

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------

# Lista de volcanes vigilados por el VAAC Buenos Aires (fuente: Smithsonian GVP,
# planilla provista por el SMN). La carpeta data/ del repo se ve dentro de los
# contenedores como /opt/airflow/data.
ARCHIVO_CATALOGO = "/opt/airflow/data/volcanes_vaac_buenos_aires.csv"

# Variables que pedimos a la Air Quality API de Open-Meteo:
# dióxido de azufre - SO2, polvo en suspensión, espesor óptico de aerosoles - AOD
VARIABLES = ["sulphur_dioxide", "dust", "aerosol_optical_depth"]

URL_AIR_QUALITY = "https://air-quality-api.open-meteo.com/v1/air-quality"

# Cuántos volcanes pedimos en cada consulta a Open-Meteo
# (la API acepta varias coordenadas separadas por coma)
VOLCANES_POR_CONSULTA = 50

TABLA_STG = "stg_calidad_aire_horaria"
TABLA_DIM = "dim_volcan"
TABLA_HECHOS = "fact_calidad_aire_horaria"
TABLA_MART = "mart_volcan_diario"


# ---------------------------------------------------------------------------
# Conexiones
# ---------------------------------------------------------------------------


def conectar_catalogo():
    """Abre una conexión a la base PostgreSQL auxiliar (servicio catalogo-db)."""
    return psycopg2.connect(
        host=os.environ["CATALOGO_HOST"],
        port=int(os.environ.get("CATALOGO_PORT", "5432")),
        dbname=os.environ["CATALOGO_DB"],
        user=os.environ["CATALOGO_USER"],
        password=os.environ["CATALOGO_PASSWORD"],
        connect_timeout=15,
    )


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


def tabla_redshift(nombre):
    """Devuelve "schema"."tabla" bien escrito (el schema empieza con un número)."""
    return sql.Identifier(os.environ["REDSHIFT_SCHEMA"], nombre)


def vacio_a_none(valor):
    """En el CSV las celdas vacías llegan como "": en la base van como NULL."""
    return valor if valor != "" else None


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------


@dag(
    dag_id="volcano_air_quality",
    schedule="@daily",                 # una vez por día, a medianoche
    start_date=datetime(2026, 12, 1),
    catchup=True,                      # completar los días que faltan (ej. si la PC estuvo apagada)
    max_active_runs=1,                 # de a un día por vez, en orden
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
                nivel_alerta      VARCHAR(30),          -- para completar más adelante
                estado            VARCHAR(50)           -- para completar más adelante
            );
        """

        # Si el volcán ya existe, se actualizan sus datos fijos.
        # nivel_alerta y estado NO se pisan, por si se completaron a mano en la base.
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
        with conn, conn.cursor() as cur:   # "with conn" hace el COMMIT al final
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
                numero_volcan          INTEGER,    -- une con dim_volcan
                fecha_hora_utc         TIMESTAMP,
                sulphur_dioxide        FLOAT,      -- SO2, µg/m³
                dust                   FLOAT,      -- polvo, µg/m³
                aerosol_optical_depth  FLOAT,      -- sin unidad
                cargado_en             TIMESTAMP DEFAULT GETDATE()
            );
            """
        ).format(tabla=tabla_redshift(TABLA_HECHOS))

        # Capa cruda: los datos como llegan de Open-Meteo. La hora queda como
        # texto ("2026-12-08T13:00"), igual que en la respuesta de la API.
        crear_stg = sql.SQL(
            """
            CREATE TABLE IF NOT EXISTS {tabla} (
                dia                    DATE,         -- día procesado
                numero_volcan          INTEGER,
                fecha_hora_utc         VARCHAR(20),  -- texto, tal como llega
                sulphur_dioxide        FLOAT,
                dust                   FLOAT,
                aerosol_optical_depth  FLOAT,
                cargado_en             TIMESTAMP DEFAULT GETDATE()
            );
            """
        ).format(tabla=tabla_redshift(TABLA_STG))

        # Data mart: resumen diario por volcán, con nombre y país incluidos
        # para poder consultarlo sin hacer JOIN.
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
        # La dimensión es chica (143 filas): se borra y se vuelve a cargar entera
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
        # Día a procesar: el día anterior a la fecha de la ejecución
        contexto = get_current_context()
        fecha_ejecucion = contexto.get("logical_date") or datetime.now()
        dia = (fecha_ejecucion - timedelta(days=1)).strftime("%Y-%m-%d")
        print(f"Procesando el día {dia} para {len(volcanes)} volcanes")

        filas = []
        # Recorremos la lista de a grupos de VOLCANES_POR_CONSULTA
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
            respuesta.raise_for_status()      # si la API falla, la tarea falla
            resultado = respuesta.json()

            # Con varias coordenadas la API devuelve una lista (una respuesta por
            # volcán, en el mismo orden); con una sola, devuelve un único objeto.
            if isinstance(resultado, dict):
                resultado = [resultado]

            for volcan, datos_volcan in zip(grupo, resultado):
                horario = datos_volcan["hourly"]
                # Listas paralelas: una de horas y una por variable.
                # La hora se guarda tal como llega ("2026-12-08T13:00"): es dato crudo.
                for i, hora in enumerate(horario["time"]):
                    filas.append(
                        [volcan["numero_volcan"], hora]
                        + [horario[variable][i] for variable in VARIABLES]
                    )
            print(f"Volcanes {inicio + 1} a {inicio + len(grupo)}: OK")

        print(f"Total: {len(filas)} filas")
        return {"dia": dia, "filas": filas}

    @task
    def cargar_stg(datos):
        # Capa cruda: se guarda todo lo que llegó, sin revisar ni transformar
        dia = datos["dia"]
        filas = [[dia] + fila for fila in datos["filas"]]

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
            # Falla sin reintentar: reintentar no arregla datos malos.
            # Los datos crudos quedan en stg_ para poder revisarlos.
            raise AirflowFailException(
                f"{len(errores)} checks de calidad con error: no se cargan los datos"
            )

        print(f"Checks de calidad OK ({len(avisos)} avisos): {len(datos['filas'])} filas")
        return datos["dia"]

    @task
    def cargar_hechos(dia):
        # Transformación con SQL dentro de Redshift (la "T" de ELT):
        # de stg_ a fact_, convirtiendo la hora de texto a fecha y hora.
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
            hora_max AS (                 -- primera hora en que el SO2 llegó al máximo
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

    # Orden de las tareas
    catalogo_listo = actualizar_catalogo()
    volcanes = leer_catalogo()
    tablas_listas = crear_tablas()
    catalogo_listo >> volcanes

    dimension = cargar_dim_volcan(volcanes)
    tablas_listas >> dimension

    datos = extraer(volcanes)
    stg = cargar_stg(datos)
    tablas_listas >> stg

    dia_validado = validar(datos, volcanes)
    stg >> dia_validado                # se valida después de guardar el crudo

    dia_en_hechos = cargar_hechos(dia_validado)
    mart = cargar_mart(dia_en_hechos)
    dimension >> mart                  # el mart usa nombre y país de dim_volcan


volcano_air_quality()
