"""Muestra un resumen de los datos cargados por el DAG en Redshift.

  1. Por día: cuántos volcanes y cuántas filas hay.
  2. Del último día: los 10 volcanes con mayor SO2 máximo.
"""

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
schema = os.getenv("REDSHIFT_SCHEMA")
hechos = sql.Identifier(schema, "fact_calidad_aire_horaria")
dim = sql.Identifier(schema, "dim_volcan")

# 3a. Resumen por día
por_dia = sql.SQL(
    """
    SELECT TRUNC(fecha_hora_utc)          AS dia,
           COUNT(DISTINCT numero_volcan)  AS volcanes,
           COUNT(*)                       AS filas
    FROM {hechos}
    GROUP BY dia
    ORDER BY dia;
    """
).format(hechos=hechos)

# 3b. Último día: los 10 volcanes con más SO2.
# El JOIN une cada medición con los datos del volcán (esquema estrella).
top_so2 = sql.SQL(
    """
    SELECT d.nombre,
           d.pais,
           MAX(f.sulphur_dioxide)         AS so2_max,
           MAX(f.dust)                    AS polvo_max,
           MAX(f.aerosol_optical_depth)   AS aod_max
    FROM {hechos} f
    JOIN {dim} d ON d.numero_volcan = f.numero_volcan
    WHERE TRUNC(f.fecha_hora_utc) = (SELECT MAX(TRUNC(fecha_hora_utc)) FROM {hechos})
    GROUP BY d.nombre, d.pais
    ORDER BY so2_max DESC NULLS LAST
    LIMIT 10;
    """
).format(hechos=hechos, dim=dim)

with conn.cursor() as cur:
    cur.execute(por_dia)
    dias = cur.fetchall()
    cur.execute(top_so2)
    top = cur.fetchall()

conn.close()


# 4. Mostrar los resultados ("-" si la API no trajo el dato)
def formato(valor, ancho, decimales):
    return f"{'-':>{ancho}}" if valor is None else f"{valor:>{ancho}.{decimales}f}"


print("Datos por día")
print(f"{'día':<12}{'volcanes':>9}{'filas':>8}")
for dia, volcanes, filas in dias:
    print(f"{str(dia):<12}{volcanes:>9}{filas:>8}")
print(f"Total: {sum(d[2] for d in dias)} filas\n")

if dias:
    print(f"Top 10 de SO2 máximo del {dias[-1][0]}")
    print(f"{'volcán':<30}{'país':<18}{'SO2 máx':>9}{'polvo máx':>11}{'AOD máx':>9}")
    for nombre, pais, so2, polvo, aod in top:
        print(
            f"{nombre[:29]:<30}{(pais or '')[:17]:<18}"
            f"{formato(so2, 9, 1)}{formato(polvo, 11, 1)}{formato(aod, 9, 2)}"
        )
