# volcano-atmosphere-pipeline

Pipeline diario de datos atmosféricos del modelo CAMS sobre volcanes (Open-Meteo + Airflow + Redshift)

## Descripción

El presente proyecto es un pipeline que obtiene cada día, para los **143 volcanes vigilados
por el Centro de Avisos de Cenizas Volcánicas de Buenos Aires (VAAC Buenos Aires - Volcanic Ash
Advisory Center)**, datos horarios de dióxido de azufre (SO2), polvo en suspensión y espesor óptico
de aerosoles (AOD) del modelo CAMS (Copernicus Atmosphere Monitoring Service | Servicio de Monitoreo Atmosférico de Copernicus), publicados por
Open-Meteo. Los datos se almacenan en Amazon Redshift, organizados en capas, y se muestra un resumen por volcán y por día.

A su vez, el proyecto se plantea como una propuesta de mejora continua para el VAAC Buenos Aires, a
cargo del Servicio Meteorológico Nacional (SMN).

> Cabe destacar que los datos provienen de un modelo de calidad del aire y no constituyen mediciones
> de ceniza volcánica.

La explicación detallada del proyecto, incluido el apartado de decisiones, se encuentra en
[docs/documentacion.md](docs/documentacion.md).

Video de demostración: [ver en Google Drive](https://drive.google.com/file/d/1aElH_Cgv-rW5QqVL3cww3PgPDd_jd1Jg/view?usp=sharing)

## Arquitectura

```mermaid
flowchart LR
    CSV["Catálogo de volcanes (CSV)"] -- "upsert" --> PG[("PostgreSQL auxiliar (catalogo-db)")]
    PG -- "catálogo (143 volcanes), diario" --> AF["Airflow 3 en Docker Compose"]
    API["Open-Meteo Air Quality API (CAMS)"] -- "datos horarios, diario" --> AF
    AF -- "dato crudo del día" --> PQ["Staging: archivo Parquet (data/staging/)"]
    PQ -- "carga del dato crudo" --> STG
    subgraph RS["Amazon Redshift"]
        STG["stg_ (bronze): dato crudo"] -- "SQL, tras los checks" --> CORE["dim_ y fact_ (silver): dato validado"]
        CORE -- "SQL" --> MART["mart_ (gold): resumen diario por volcán"]
    end
    MART -- "consulta" --> USO["scripts/check_volcano_data.py"]
    MART -- "consulta" --> GRAF["scripts/grafico_so2.py: gráfico de SO2"]
```

- **Docker Compose** levanta Airflow 3 (LocalExecutor) y la base PostgreSQL auxiliar con el catálogo
  de volcanes.
- **Airflow** ejecuta el DAG `volcano_air_quality` una vez por día y procesa el día anterior.
- **Staging en Parquet**: el dato crudo de cada día se guarda primero en un archivo Parquet
  (`data/staging/calidad_aire_<día>.parquet`) y desde ese archivo se carga en Redshift.
- **Redshift** almacena los datos en tres capas, siguiendo un enfoque ELT (Extract | Extraer, Load |Cargar, Transform | Transformar):
  el dato crudo se carga primero y luego se transforma con SQL dentro de Redshift.

## Capas de datos

Las capas se distinguen por el prefijo de cada tabla, dentro de un único schema. La organización
equivale a la arquitectura medallón (bronze, silver y gold).

| Capa | Medallón | Tabla | Contenido |
|---|---|---|---|
| Staging | Bronze | `stg_calidad_aire_horaria` | Datos crudos, tal como los entrega Open-Meteo (la hora se conserva como texto) |
| Core | Silver | `dim_volcan`, `fact_calidad_aire_horaria` | Datos validados, organizados en un esquema estrella |
| Mart | Gold | `mart_volcan_diario` | Resumen diario por volcán: SO2 máximo y promedio, hora del máximo, polvo y AOD |

## Ejecución diaria (DAG `volcano_air_quality`)

1- `actualizar_catalogo`: carga o actualiza el catálogo de volcanes en la base auxiliar.

2- `leer_catalogo`: obtiene los volcanes a procesar.

3- `crear_tablas`: crea en Redshift las tablas de las tres capas, si no existen.

4- `cargar_dim_volcan`: copia el catálogo a `dim_volcan`.

5- `extraer`: solicita a Open-Meteo los datos horarios de la ventana de la ejecución (el día que
termina en `data_interval_end`), en grupos de 50 volcanes. Es una extracción incremental: cada
ejecución pide sólo su día.

6- `guardar_parquet`: guarda los datos crudos del día en un archivo Parquet (staging).

7- `cargar_stg`: lee el archivo Parquet y carga los datos crudos en `stg_`.

8- `validar`: aplica los checks de calidad. Ante un error, la tarea falla y no se continúa con la carga.

9- `cargar_hechos`: transforma con SQL los datos de `stg_` a `fact_`.

10- `cargar_mart`: calcula con SQL el resumen diario por volcán.

Cada carga elimina primero los datos del día y luego los vuelve a insertar, y el archivo Parquet del
día se sobrescribe, de modo que volver a ejecutar un día no genera filas duplicadas (carga idempotente). Con `catchup=True` y
`max_active_runs=1`, Airflow completa automáticamente, de a un día por vez, los días en que la PC
estuvo apagada o desconectada (en redes que bloquean el puerto 5439, la corrida falla).

## Cómo ejecutarlo

Requisitos: Docker Desktop, Python 3.12 y un archivo `.env` con las credenciales de Redshift (ver
`.env.example`). El archivo `.env` no se sube al repositorio.

```powershell
docker compose up airflow-init      # sólo la primera vez: para preparar la base de Airflow
docker compose up -d                # levanta Airflow en segundo plano
```

Interfaz web: http://localhost:8080 (desde allí se activa el DAG `volcano_air_quality`).

Para apagarlo: `docker compose down` (sin `-v`, para conservar las bases de Airflow y del catálogo y no borrar todo).

Carga de días anteriores a la primera ejecución (backfill), de a un día por vez:

```powershell
docker compose exec airflow-scheduler airflow backfill create --dag-id volcano_air_quality --from-date 2026-12-01 --to-date 2026-12-09 --reprocess-behavior failed --max-active-runs 1
```

Consulta de los resultados y ejecución de los tests (desde el entorno virtual de Python):

```powershell
pip install -r requirements.txt
python scripts/check_volcano_data.py   # filas por día en cada capa y top 10 de SO2 del último día
python scripts/grafico_so2.py          # gráfico del SO2 máximo diario comparando dos volcanes, definición que con el tiempo puede cambiar (docs/img/so2_diario_al_<día>.png)
python -m pytest -v                    # tests de las transformaciones y de los checks de calidad
```

> Redshift utiliza el puerto 5439, que puede estar bloqueado en algunas redes institucionales. En ese
> caso, la ejecución debe realizarse desde otra red.

## Tests e integración continua

- `tests/test_transformaciones.py`: 5 tests de las transformaciones de la respuesta de Open-Meteo
  (conversión a filas por volcán y hora, día que procesa cada ejecución).
- `tests/test_calidad.py`: 9 tests de los checks de calidad.

Los tests no necesitan Docker, Redshift ni internet. GitHub Actions
(`.github/workflows/tests.yml`) los ejecuta en cada Pull Request y en cada push a `main`. Los
cambios se incorporan a `main` mediante Pull Requests con los tests en verde.

## Estructura del repositorio

```
dags/
  volcano_air_quality_dag.py       DAG: catálogo + Open-Meteo + capas en Redshift
  calidad.py                       checks de calidad de los datos
  transformaciones.py              transformaciones de la respuesta de Open-Meteo (testeables)
data/
  volcanes_vaac_buenos_aires.csv   catálogo de volcanes (VAAC Buenos Aires - SMN)
  staging/                         archivos Parquet con el dato crudo de cada día (no se suben al repositorio)
docs/
  documentacion.md                 documentación detallada y decisiones tomadas
  img/                             imágenes de la documentación (mapa de los VAAC y gráfico de SO2)
scripts/
  check_redshift.py                prueba de conexión a Redshift
  check_volcano_data.py            resumen de los datos cargados y top 10 de SO2 (muestra el consumo del data mart)
  grafico_so2.py                   gráfico del SO2 máximo diario de dos volcanes (muestra el consumo del data mart)
tests/
  test_calidad.py                  tests de los checks de calidad (pytest)
  test_transformaciones.py         tests de las transformaciones (pytest)
.github/workflows/tests.yml        integración continua: ejecuta los tests en GitHub Actions
plugins/                           (vacío)
docker-compose.yaml                servicios de Airflow + base PostgreSQL auxiliar (catalogo-db)
requirements.txt                   dependencias de Python para los scripts y los tests
pytest.ini                         configuración de pytest
.env.example                       modelo del archivo de credenciales
```

## Catálogo de volcanes

Fuente: planilla de volcanes del Smithsonian Global Volcanism Program (GVP, junio 2023) provista por
el SMN de la que  se filtran los  **143 volcanes vigilados por el VAAC Buenos Aires**. Se guarda en la base
PostgreSQL auxiliar (`catalogo-db`, tabla `volcanes`) y el DAG la copia a Redshift como `dim_volcan`.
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
| `nivel_alerta` | Nivel de alerta (a completar en una etapa posterior) |
| `estado` | Estado de actividad (a completar en una etapa posterior) |

## Modelo de datos (esquema estrella)

- `dim_volcan`: un registro por volcán (copia del catálogo).
- `fact_calidad_aire_horaria`: una fila por volcán y hora con SO2 (`sulphur_dioxide`, µg/m³), polvo
  (`dust`, µg/m³) y espesor óptico de aerosoles (`aerosol_optical_depth`, sin unidad). Se une con
  `dim_volcan` por `numero_volcan`.
- `mart_volcan_diario`: una fila por volcán y día con `so2_max`, `so2_prom`, `hora_so2_max`,
  `polvo_max`, `polvo_prom` y `aod_max`. Incluye nombre y país, para que pueda consultarse sin JOIN.

## Calidad de datos

Antes de la carga en `fact_`, la tarea `validar` revisa la completitud (24 horas por volcán), la
unicidad (sin volcán-hora repetidos), la validez (horas del día procesado y valores no negativos) y
la integridad (volcanes del catálogo). Ante un error no se carga ningún dato; los valores vacíos y el
polvo superior a 1000 µg/m³ generan sólo un aviso, ya que pueden ser reales (en un futuro esto se revisará según los umbrales definidos). Los checks cuentan con
tests automáticos (`tests/test_calidad.py`).

## Consumo de los datos

El data mart `mart_volcan_diario` se consulta con dos scripts:

- `scripts/check_volcano_data.py`: filas por día en cada capa y los 10 volcanes con mayor SO2 del
  último día.
- `scripts/grafico_so2.py`: gráfico de la evolución diaria del SO2 máximo de los volcanes elegidos
  (por defecto Ubinas y Sabancaya; la lista se puede modificar al principio del script). El nombre
  del archivo lleva el último día con datos, de modo que cada ejecución con un día nuevo genera un
  gráfico nuevo y se conservan los anteriores (decisión para esta entrega, esto puede cambiar a futuro).

![SO2 máximo diario de Ubinas y Sabancaya, del 30/11 al 15/12](docs/img/so2_diario_al_2026-12-15.png)

Al día siguiente, con la nueva ejecución del DAG, el script genera un gráfico nuevo que incluye el 16/12:

![SO2 máximo diario de Ubinas y Sabancaya, del 30/11 al 16/12](docs/img/so2_diario_al_2026-12-16.png)

## Componentes adicionales implementados

- Esquema estrella (`dim_volcan` + `fact_calidad_aire_horaria`).
- Enfoque ELT en capas (`stg_`, `dim_`/`fact_`, `mart_`).
- Data mart (`mart_volcan_diario`).
- Base SQL auxiliar (PostgreSQL con el catálogo de volcanes).
- Checks de calidad propios, con tests en pytest.

## Limitaciones

➢ Los datos corresponden a un modelo (CAMS) y no a mediciones de ceniza volcánica.

➢ La resolución del modelo es de unos 40 km, por lo que volcanes cercanos presentan valores idénticos (ej. El Misti y Cerro Nicholson).

➢ La elevación del modelo es menor que la altura real del cráter, debido al relieve suavizado.

➢ La ejecución está pensada para una sola PC (LocalExecutor).

➢ La dimensión se reemplaza completa en cada ejecución; con un catálogo de mayor tamaño convendría una actualización incremental (upsert).

## Próximos pasos

➢ Incorporar el viento a la altura del cráter (Weather API de Open-Meteo), para estimar hacia dónde se desplazaría la pluma de ceniza.

➢ Sumar el estado y el nivel de alerta de cada volcán, y los avisos de ceniza del VAAC Buenos Aires.

➢ Desarrollar un mapa con la ubicación de cada volcán y sus datos, como herramienta para el SMN.

## Lista de acrónimos

- AOD: Aerosol Optical Depth (espesor óptico de aerosoles)
- CAMS: Copernicus Atmosphere Monitoring Service
- ELT: Extract, Load, Transform
- GVP: Global Volcanism Program (Smithsonian Institution)
- SMN: Servicio Meteorológico Nacional
- SO2: dióxido de azufre
- VAAC: Volcanic Ash Advisory Center (Centro de Avisos de Cenizas Volcánicas)
