"""Resumen de los datos cargados por el DAG en Redshift.

  1- Por día: cantidad de filas en cada capa (stg_ crudo, fact_ validado y
     mart_ resumen) y cantidad de volcanes.
  2- Último día del data mart (mart_volcan_diario): los 10 volcanes con mayor
     SO2 máximo. Muestra la forma de consumo del resultado del pipeline.
"""

import os

import psycopg2
from dotenv import load_dotenv
from psycopg2 import sql

# 1- Lectura de las variables del archivo .env
load_dotenv()

# 2- Conexión con Redshift
conn = psycopg2.connect(
    host=os.getenv("REDSHIFT_HOST"),
    port=int(os.getenv("REDSHIFT_PORT", "5439")),
    dbname=os.getenv("REDSHIFT_DB"),
    user=os.getenv("REDSHIFT_USER"),
    password=os.getenv("REDSHIFT_PASSWORD"),
    connect_timeout=15,
)

# Nombres completos "schema"."tabla" (el nombre del schema comienza con un número)
schema = os.getenv("REDSHIFT_SCHEMA")
stg = sql.Identifier(schema, "stg_calidad_aire_horaria")
hechos = sql.Identifier(schema, "fact_calidad_aire_horaria")
mart = sql.Identifier(schema, "mart_volcan_diario")

# 3a- Resumen por día de las tres capas.
# Cada tabla se cuenta por separado y los resultados se unen por día. Con LEFT
# JOIN, si una capa no tiene datos de un día, ese valor aparece vacío.
por_dia = sql.SQL(
    """
    WITH f AS (
        SELECT TRUNC(fecha_hora_utc) AS dia,
               COUNT(DISTINCT numero_volcan) AS volcanes,
               COUNT(*) AS filas
        FROM {hechos} GROUP BY 1
    ),
    s AS (SELECT dia, COUNT(*) AS filas FROM {stg} GROUP BY 1),
    m AS (SELECT dia, COUNT(*) AS filas FROM {mart} GROUP BY 1)
    SELECT f.dia, f.volcanes, s.filas, f.filas, m.filas
    FROM f
    LEFT JOIN s ON s.dia = f.dia
    LEFT JOIN m ON m.dia = f.dia
    ORDER BY f.dia;
    """
).format(hechos=hechos, stg=stg, mart=mart)

# 3b- Último día del data mart: los 10 volcanes con mayor SO2.
# El mart ya contiene el resumen diario por volcán, con nombre y país, por lo
# que no es necesario realizar cálculos ni JOIN.
top_so2 = sql.SQL(
    """
    SELECT dia, nombre, pais, so2_max, hora_so2_max, polvo_max, aod_max
    FROM {mart}
    WHERE dia = (SELECT MAX(dia) FROM {mart})
    ORDER BY so2_max DESC NULLS LAST
    LIMIT 10;
    """
).format(mart=mart)

with conn.cursor() as cur:
    cur.execute(por_dia)
    dias = cur.fetchall()
    cur.execute(top_so2)
    top = cur.fetchall()

conn.close()


# 4- Presentación de resultados ("-" indica que la API no informó el dato).
# Las unidades figuran en el encabezado de cada columna: SO2 y polvo en µg/m³
# (microgramos por metro cúbico); el AOD es adimensional.
def formato(valor, ancho, decimales):
    # ">" alinea a la derecha, de modo que los decimales quedan alineados
    return f"{'-':>{ancho}}" if valor is None else f"{valor:>{ancho}.{decimales}f}"


print("Datos por día (filas en cada capa)")
print(f"{'día':<12}{'volcanes':>10}{'stg_':>8}{'fact_':>8}{'mart_':>8}")
for dia, volcanes, filas_stg, filas_fact, filas_mart in dias:
    print(
        f"{str(dia):<12}{volcanes:>10}{filas_stg or '-':>8}"
        f"{filas_fact:>8}{filas_mart or '-':>8}"
    )
print(f"Total en fact_: {sum(d[3] for d in dias)} filas\n")

if top:
    print(f"Top 10 de SO2 máximo del {top[0][0]} (data mart)")
    # Encabezado en dos renglones: nombre de la columna y unidad
    print(
        f"{'volcán':<24}{'país':<17}{'SO2 máx':>10}{'hora SO2 máx':>14}"
        f"{'polvo máx':>11}{'AOD máx':>14}"
    )
    print(f"{'':<41}{'(µg/m³)':>10}{'(UTC)':>14}{'(µg/m³)':>11}{'(sin unidad)':>14}")
    for _, nombre, pais, so2, hora, polvo, aod in top:
        hora_texto = hora.strftime("%H:%M") if hora else "-"
        print(
            f"{nombre[:23]:<24}{(pais or '')[:16]:<17}"
            f"{formato(so2, 10, 1)}{hora_texto:>14}"
            f"{formato(polvo, 11, 1)}{formato(aod, 14, 2)}"
        )
else:
    print("El data mart todavía está vacío: se llena con la próxima corrida del DAG.")
