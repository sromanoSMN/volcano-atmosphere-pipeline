"""Prueba la conexión a Redshift usando las credenciales del archivo .env."""

import os

import psycopg2
from dotenv import load_dotenv

# 1. Leer las variables del archivo .env
load_dotenv()
schema = os.getenv("REDSHIFT_SCHEMA")

# 2. Abrir la conexión con Redshift
conn = psycopg2.connect(
    host=os.getenv("REDSHIFT_HOST"),
    port=int(os.getenv("REDSHIFT_PORT", "5439")),
    dbname=os.getenv("REDSHIFT_DB"),
    user=os.getenv("REDSHIFT_USER"),
    password=os.getenv("REDSHIFT_PASSWORD"),
    connect_timeout=15,
)

# 3. Hacer un par de consultas simples para confirmar que funciona
with conn.cursor() as cur:
    cur.execute("SELECT current_user, current_database();")
    usuario, base = cur.fetchone()
    print(f"Conectada como: {usuario}")
    print(f"Base de datos:  {base}")

    cur.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = %s;",
        (schema,),
    )
    cantidad = cur.fetchone()[0]
    print(f"Tablas en el schema {schema}: {cantidad}")

conn.close()
print("Conexión OK")