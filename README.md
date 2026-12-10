# volcano-atmosphere-pipeline
Pipeline diario de monitoreo atmosférico sobre volcanes (Open-Meteo + Airflow + Redshift)

## Cómo levantar Airflow (local, con Docker)

Requisitos: Docker Desktop abierto y un archivo `.env` con las credenciales de Redshift (ver `.env.example`).

```powershell
docker compose up airflow-init      # sólo la primera vez: prepara la base de Airflow
docker compose up -d                # levanta Airflow en segundo plano
```

Interfaz web: http://localhost:8080

Para apagarlo: `docker compose down`

## Estructura

```
dags/                      DAGs de Airflow
  volcano_air_quality_dag.py   catálogo PostgreSQL + Open-Meteo (calidad del aire) -> Redshift
data/
  volcanes_vaac_buenos_aires.csv   catálogo de volcanes (VAAC Buenos Aires)
plugins/                   (vacío por ahora)
scripts/check_redshift.py       prueba de conexión a Redshift
scripts/check_volcano_data.py   resumen de los datos cargados en Redshift
docker-compose.yaml        servicios de Airflow + base PostgreSQL auxiliar (catalogo-db)
```

## Catálogo de volcanes

Fuente: planilla de volcanes del Smithsonian Global Volcanism Program (junio 2023) provista por el SMN,
filtrada a los **143 volcanes vigilados por el VAAC Buenos Aires**. Se guarda en la base PostgreSQL
auxiliar (`catalogo-db`, tabla `volcanes`) y el DAG la copia a Redshift como `dim_volcan`.
Para agregar volcanes alcanza con sumar filas al CSV.

| Columna | Descripción |
|---|---|
| `numero_volcan` | Número de volcán (código del Smithsonian GVP). Clave del catálogo |
| `nombre` | Nombre del volcán |
| `latitud` | Latitud (grados decimales) |
| `longitud` | Longitud (grados decimales) |
| `pais` | País (puede ser compartido, ej. "Chile-Argentina") |
| `altura_nivel_mar` | Altura del cráter sobre el nivel medio del mar (m) |
| `vaac` | VAAC responsable |
| `nivel_alerta` | Nivel de alerta (a completar más adelante) |
| `estado` | Estado de actividad (a completar más adelante) |

## Modelo de datos en Redshift (esquema estrella)

- `dim_volcan`: un registro por volcán (copia del catálogo).
- `fact_calidad_aire_horaria`: una fila por volcán y hora con SO2 (`sulphur_dioxide`, µg/m³),
  polvo (`dust`, µg/m³) y espesor óptico de aerosoles (`aerosol_optical_depth`). Se une con
  `dim_volcan` por `numero_volcan`.

> Los datos de Open-Meteo Air Quality son salidas de un modelo (CAMS), no mediciones de ceniza volcánica.
