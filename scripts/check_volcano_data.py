"""Muestra un resumen de los datos cargados por el DAG en Redshift."""

import os

import psycopg2
from dotenv import load_dotenv
from psycopg2 import sql

# 1. Leer las variables del archivo .env
load_dotenv()

# 2. Abrir la conexión con Redshift
conn = psycopg2.connect(
    host=os.getenv("REDSHIFT_HOST"),
    port=int(os.getenv("REDSHIFT_PORT", "5439")),
    dbname=os.getenv("REDSHIFT_DB"),
    user=os.getenv("REDSHIFT_USER"),
    password=os.getenv("REDSHIFT_PASSWORD"),
    connect_timeout=15,
)

# "schema"."tabla" bien escrito (el schema empieza con un número)
tabla = sql.Identifier(os.getenv("REDSHIFT_SCHEMA"), "volcano_air_quality_hourly")

# 3. Contar filas por volcán y por día, con el máximo de cada variable
consulta = sql.SQL(
    """
    SELECT volcan,
           TRUNC(fecha_hora_utc)        AS dia,
           COUNT(*)                     AS horas,
           MAX(sulphur_dioxide)         AS so2_max,
           MAX(dust)                    AS polvo_max,
           MAX(aerosol_optical_depth)   AS aod_max
    FROM {tabla}
    GROUP BY volcan, dia
    ORDER BY dia, volcan;
    """
).format(tabla=tabla)

with conn.cursor() as cur:
    cur.execute(consulta)
    filas = cur.fetchall()

conn.close()

# 4. Mostrar el resultado como tabla ("-" si la API no trajo el dato)
def formato(valor, ancho, decimales):
    return f"{'-':>{ancho}}" if valor is None else f"{valor:>{ancho}.{decimales}f}"


print(
    f"{'volcán':<25}{'día':<12}{'horas':>6}"
    f"{'SO2 máx':>10}{'polvo máx':>11}{'AOD máx':>9}"
)
for volcan, dia, horas, so2, polvo, aod in filas:
    print(
        f"{volcan:<25}{str(dia):<12}{horas:>6}"
        f"{formato(so2, 10, 1)}{formato(polvo, 11, 1)}{formato(aod, 9, 2)}"
    )
print(f"Total: {sum(f[2] for f in filas)} filas")
