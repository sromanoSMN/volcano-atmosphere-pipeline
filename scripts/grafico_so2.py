"""Gráfico de la evolución diaria del SO2 máximo de algunos volcanes.

Lee el data mart (mart_volcan_diario) en Redshift y guarda un PNG en
docs/img/so2_diario_al_<último día>.png. Como el nombre lleva el último día
con datos, cada día nuevo genera un archivo nuevo y los anteriores se
conservan: así se puede comparar cómo crece la ingesta. Es un ejemplo de cómo se consume el resultado del
pipeline: el mart ya tiene el resumen diario por volcán, así que alcanza con
una consulta simple, sin cálculos ni JOIN.

Se ejecuta desde la carpeta del repositorio con:
    python scripts/grafico_so2.py
"""

import os
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # sólo guarda el archivo, no abre ninguna ventana
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import psycopg2
from dotenv import load_dotenv
from psycopg2 import sql

# 1- Volcanes a graficar (número de volcán del Smithsonian GVP).
# Se pueden agregar o quitar volcanes editando esta lista.
VOLCANES = {
    354020: "Ubinas",
    354006: "Sabancaya",
}

CARPETA_SALIDA = Path(__file__).resolve().parent.parent / "docs" / "img"

# 2- Lectura de las variables del archivo .env y conexión con Redshift
load_dotenv()

conn = psycopg2.connect(
    host=os.getenv("REDSHIFT_HOST"),
    port=int(os.getenv("REDSHIFT_PORT", "5439")),
    dbname=os.getenv("REDSHIFT_DB"),
    user=os.getenv("REDSHIFT_USER"),
    password=os.getenv("REDSHIFT_PASSWORD"),
    connect_timeout=15,
)

schema = os.getenv("REDSHIFT_SCHEMA")
mart = sql.Identifier(schema, "mart_volcan_diario")

# 3- Consulta al data mart: SO2 máximo de cada día para los volcanes elegidos
consulta = sql.SQL(
    """
    SELECT numero_volcan, dia, so2_max
    FROM {mart}
    WHERE numero_volcan IN %s
    ORDER BY numero_volcan, dia;
    """
).format(mart=mart)

with conn.cursor() as cur:
    cur.execute(consulta, (tuple(VOLCANES),))
    filas = cur.fetchall()

conn.close()

if not filas:
    raise SystemExit("El data mart no tiene datos de esos volcanes.")

# 4- Una serie (lista de días y de valores) por volcán
series = {numero: ([], []) for numero in VOLCANES}
for numero, dia, so2 in filas:
    dias, valores = series[numero]
    dias.append(dia)
    valores.append(None if so2 is None else float(so2))  # si la API no informó el dato queda vacío (hueco en la línea)

# 5- Gráfico
fig, ax = plt.subplots(figsize=(10, 5))
for numero, (dias, valores) in series.items():
    ax.plot(dias, valores, marker="o", label=VOLCANES[numero])

primer_dia = min(f[1] for f in filas)
ultimo_dia = max(f[1] for f in filas)
ax.set_title(f"SO2 máximo diario (modelo CAMS, Open-Meteo) – {primer_dia:%d/%m} al {ultimo_dia:%d/%m/%Y}")
ax.set_xlabel("Día")
ax.set_ylabel("SO2 máximo (µg/m³)")
ax.xaxis.set_major_formatter(mdates.DateFormatter("%d/%m"))
ax.grid(alpha=0.3)
ax.legend()
fig.autofmt_xdate()
fig.tight_layout()

# El nombre del archivo lleva el último día con datos (ej. so2_diario_al_2026-12-15.png)
ARCHIVO_SALIDA = CARPETA_SALIDA / f"so2_diario_al_{ultimo_dia:%Y-%m-%d}.png"
CARPETA_SALIDA.mkdir(parents=True, exist_ok=True)
fig.savefig(ARCHIVO_SALIDA, dpi=120)
print(f"Gráfico guardado en {ARCHIVO_SALIDA}")
print(f"{len(filas)} valores leídos del data mart ({len(VOLCANES)} volcanes).")
