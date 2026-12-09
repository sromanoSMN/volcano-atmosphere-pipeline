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
  volcano_air_quality_dag.py   Open-Meteo (calidad del aire) -> Redshift
plugins/                   (vacío por ahora)
scripts/check_redshift.py  prueba de conexión a Redshift
docker-compose.yaml        servicios de Airflow
```

> Los datos de Open-Meteo Air Quality son salidas de un modelo (CAMS), no mediciones de ceniza volcánica.
