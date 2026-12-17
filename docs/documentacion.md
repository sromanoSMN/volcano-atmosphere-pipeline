# Documentación detallada: volcano-atmosphere-pipeline

Diciembre de 2026.

El resumen del proyecto y las instrucciones de ejecución se encuentran en el [README](../README.md).
En este documento se desarrolla el contexto, la arquitectura, el modelo de datos y las decisiones tomadas para su realización.

## Índice

1- Introducción

2- Contexto y motivación

3- Objetivos

4- Alcance y límites del proyecto

5- Fuentes de datos

6- Arquitectura y servicios

7- Pipeline: el DAG tarea por tarea

8- Modelo de datos

9- Calidad de datos

10- Consumo de los datos

11- Decisiones

12- Limitaciones

13- Próximos pasos y propuesta de evolución

14- Lista de acrónimos

## 1- Introducción

El presente proyecto consiste en un pipeline de datos que obtiene, en forma diaria y automática,
información atmosférica del modelo CAMS (Copernicus Atmosphere Monitoring Service) en la ubicación de
cada uno de los 143 volcanes vigilados por el Centro de Avisos de Cenizas Volcánicas de Buenos Aires
(VAAC Buenos Aires - Volcanic Ash Advisory Center). Las variables estudiadas son el dióxido de azufre
(SO2), el polvo en suspensión y el espesor óptico de aerosoles (AOD).

Los datos se orquestan con Apache Airflow, ejecutado en Docker Compose. El dato crudo de cada día se
guarda primero en un archivo Parquet (staging) y luego se almacena en Amazon Redshift siguiendo un enfoque ELT (Extract, Load, Transform), organizados en capas y en un esquema
estrella. Como resultado se obtiene un resumen diario por volcán (data mart), preparado para su
consulta.

## 2- Contexto y motivación

El VAAC Buenos Aires, a cargo del Servicio Meteorológico Nacional (SMN), es uno de los nueve centros
designados por la Organización de Aviación Civil Internacional (OACI) para emitir avisos de ceniza
volcánica destinados a la aviación. Su área de responsabilidad incluye volcanes de Argentina, Chile,
Perú, Bolivia, la Antártida y las islas del Atlántico Sur.
El área de responsabilidad del VAAC Buenos Aires está comprendida entre los 10° y 90° de latitud Sur
y entre los 10° y 90° de longitud Oeste (https://vaac.smn.gob.ar/vaac/buenosaires/responsabilidad.php?lang=es).

![Áreas de responsabilidad de los VAAC de la OACI](img/mapa_vaac_oaci.webp)

*Figura 1: áreas de responsabilidad de los nueve VAAC de la OACI. Fuente: OACI (situación al 23 de
agosto de 2019).*

En este sentido, no se identificó una herramienta pública que relacione día a día cada volcán del
VAAC Buenos Aires con estas variables atmosféricas. Las herramientas existentes (ver apartado 11)
ofrecen imágenes, mapas o alertas por evento, pero no una serie diaria tabular por volcán. Por lo
tanto, se plantea un pipeline que genera esa información de forma automática.

A su vez, el proyecto se plantea como una propuesta de
mejora continua para el VAAC Buenos Aires. Cabe destacar que aún se encuentra en curso el relevamiento
de las necesidades concretas del organismo (ver apartado 13).

## 3- Objetivos

**Objetivo general**

Desarrollar un pipeline de datos de punta a punta que integre, en forma diaria, el catálogo de
volcanes del VAAC Buenos Aires con datos atmosféricos del modelo CAMS, y que los deje disponibles para
su consulta en un data warehouse.

**Objetivos específicos**

➢ Mantener un catálogo de volcanes en una base de datos auxiliar, editable y escalable.

➢ Extraer diariamente los datos horarios de SO2, polvo y AOD en la ubicación de cada volcán.

➢ Almacenar los datos en Redshift en capas (crudo, validado y resumido).

➢ Validar la calidad de los datos antes de su carga.

➢ Generar un resumen diario por volcán que pueda consultarse de forma sencilla.

## 4- Alcance y límites del proyecto

El alcance del proyecto comprende la ingesta diaria, el almacenamiento en capas, los checks de calidad
y el resumen diario por volcán. Quedan fuera del alcance:

➢ La incorporación del viento y de los avisos de ceniza (VAA) del VAAC Buenos Aires.

➢ El registro del estado y del nivel de alerta de cada volcán.

➢ La visualización en un mapa.

Estos puntos se desarrollan como próximos pasos en el apartado 13.

## 5- Fuentes de datos

**5.1- Catálogo de volcanes**

Se utiliza la planilla de volcanes del Smithsonian Global Volcanism Program (GVP), versión de junio de
2023, provista por un meteorólogo del SMN (1324 volcanes). Se filtran los volcanes cuyo VAAC
responsable es Buenos Aires: 143 volcanes, sin valores nulos ni duplicados. Se incluyen todos, también
el volcán submarino Protector Seamounts y los 11 volcanes de las islas del Atlántico Sur.

El resultado se guarda en `data/volcanes_vaac_buenos_aires.csv`. Las columnas se describen en el
diccionario de datos (apartado 8.3).

**5.2- Open-Meteo Air Quality API**

Open-Meteo publica en forma gratuita y sin clave los datos del modelo CAMS. Fuera de Europa utiliza
CAMS global, con una resolución aproximada de 40 km. Se solicitan, para cada volcán y en formato
horario (UTC), las siguientes variables:

| Variable | Descripción | Unidad |
|---|---|---|
| `sulphur_dioxide` | Dióxido de azufre (SO2) | µg/m³ |
| `dust` | Polvo en suspensión | µg/m³ |
| `aerosol_optical_depth` | Espesor óptico de aerosoles (AOD) | sin unidad |

La API admite varias coordenadas en una misma consulta, por lo que los volcanes se solicitan en grupos
de 50 (tres consultas por cada día).

> Los datos provienen de un modelo de calidad del aire y no constituyen mediciones de ceniza
> volcánica.

## 6- Arquitectura y servicios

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

El archivo `docker-compose.yaml` define los siguientes servicios:

| Servicio | Función |
|---|---|
| `postgres` | Base de datos interna de Airflow (metadatos) |
| `airflow-init` | Inicializa la base de Airflow y finaliza (sólo la primera vez) |
| `airflow-apiserver` | Interfaz web, en http://localhost:8080 |
| `airflow-scheduler` | Planifica y ejecuta las tareas (LocalExecutor) |
| `airflow-dag-processor` | Lee los archivos de la carpeta `dags/` |
| `catalogo-db` | Base PostgreSQL auxiliar con el catálogo de volcanes (puerto 5433 en la PC) |

Se utiliza la imagen `apache/airflow:3.1.8-python3.12`, de la generación actual
de Airflow (Airflow 3). Las credenciales de Redshift se leen del archivo `.env`, que no se sube al repositorio.

Los contenedores pueden eliminarse y volver a crearse sin pérdida de información, ya que los datos de
Airflow y del catálogo se guardan en volúmenes persistentes. Por ese motivo, el entorno se apaga con
`docker compose down`, sin la opción `-v`. Redshift, por su parte, se encuentra fuera de Docker.

## 7- Pipeline: el DAG tarea por tarea

El DAG `volcano_air_quality` se ejecuta una vez por día a las 00 HOA (03 UTC) (`@daily`) y procesa el día anterior. La
extracción es incremental: cada ejecución pide sólo su ventana de datos, el día completo que termina
en `data_interval_end` (ej. la ejecución de las 00 HOA del 17/12 procesa el 16/12). Las tareas son
las siguientes:

| Orden | Tarea | Descripción |
|---|---|---|
| 1 | `actualizar_catalogo` | Carga el CSV en la tabla `volcanes` de la base auxiliar. Si el volcán ya existe, actualiza sus datos fijos sin modificar `nivel_alerta` ni `estado` (upsert) |
| 2 | `leer_catalogo` | Obtiene de la base auxiliar los volcanes a procesar |
| 3 | `crear_tablas` | Crea en Redshift las tablas de las tres capas, si no existen |
| 4 | `cargar_dim_volcan` | Copia el catálogo completo a `dim_volcan` |
| 5 | `extraer` | Solicita a Open-Meteo los datos horarios del día, en grupos de 50 volcanes, y convierte la respuesta en filas (una por volcán y hora) con las funciones de `dags/transformaciones.py` |
| 6 | `guardar_parquet` | Guarda los datos crudos del día en `data/staging/calidad_aire_<día>.parquet` (staging) |
| 7 | `cargar_stg` | Lee el archivo Parquet y carga los datos crudos, sin modificaciones, en `stg_calidad_aire_horaria` |
| 8 | `validar` | Aplica los checks de calidad (apartado 9). Ante un error, la tarea falla y no se continúa con la carga |
| 9 | `cargar_hechos` | Transforma con SQL los datos del día de `stg_` a `fact_` (conversión de la hora de texto a fecha y hora) |
| 10 | `cargar_mart` | Calcula con SQL el resumen diario por volcán en `mart_volcan_diario` |

**Configuración del DAG**

➢ `catchup=True`: al levantar Airflow, se completan automáticamente los días en que la PC estuvo apagada.

➢ `max_active_runs=1`: los días pendientes se procesan de a uno, en orden cronológico.

➢ Reintentos: 2, con 5 minutos de espera, ante fallas transitorias (ej. cortes de conexión).

**Carga idempotente**

Cada carga elimina primero los datos del día y luego los vuelve a insertar, dentro de una misma
transacción, y el archivo Parquet del día se sobrescribe. De este modo, volver a ejecutar un día no
genera filas duplicadas.

**Ingesta incremental y backfill**

Cada ejecución agrega un nuevo día de datos (143 volcanes por 24 horas, 3432 filas), por lo que la
información no es estática y crece en forma diaria. Para cargar los días anteriores a la primera
ejecución se utilizó un backfill, de a un día por vez:

```powershell
docker compose exec airflow-scheduler airflow backfill create --dag-id volcano_air_quality --from-date 2026-12-01 --to-date 2026-12-09 --reprocess-behavior failed --max-active-runs 1
```

La opción `--max-active-runs 1` es necesaria, ya que el backfill no respeta el `max_active_runs` del
DAG. Sin ella, se lanzaron todos los días a la vez y Open-Meteo respondió con el error 429 (Too Many
Requests), dado que cuenta cada coordenada como una consulta.

## 8- Modelo de datos

**8.1- Capas**

Antes de Redshift, el dato crudo de cada día se guarda en un archivo Parquet (`data/staging/`), que
funciona como área de staging: es un formato columnar, comprimido y tipado, y permite volver a cargar
un día sin consultar nuevamente la API.

Dentro de Redshift, las capas se distinguen por el prefijo de cada tabla, en un único schema. La
organización sigue la convención habitual de un data warehouse (staging, core y marts) y equivale a
la arquitectura medallón (bronze, silver y gold).

| Capa | Medallón | Tabla | Contenido |
|---|---|---|---|
| Staging | Bronze | `stg_calidad_aire_horaria` | Datos crudos, tal como los entrega Open-Meteo |
| Core | Silver | `dim_volcan`, `fact_calidad_aire_horaria` | Datos validados, en esquema estrella |
| Mart | Gold | `mart_volcan_diario` | Resumen diario por volcán |

Si la validación falla, el dato crudo permanece en `stg_` para su revisión.

**8.2- Esquema estrella**

La tabla de hechos `fact_calidad_aire_horaria` contiene las mediciones del modelo (una fila por volcán
y por hora) y se relaciona con la dimensión `dim_volcan` mediante `numero_volcan`. El esquema puede
crecer sin modificar las tablas existentes: las futuras tablas de hechos (apartado 13) se unirían a la
misma dimensión.

**8.3- Diccionario de datos**

`dim_volcan` (y tabla `volcanes` de la base auxiliar)

| Columna | Tipo | Descripción |
|---|---|---|
| `numero_volcan` | INTEGER | Número de volcán (código del Smithsonian GVP). Clave primaria |
| `nombre` | VARCHAR | Nombre del volcán |
| `latitud` | FLOAT | Latitud (grados decimales) |
| `longitud` | FLOAT | Longitud (grados decimales) |
| `pais` | VARCHAR | País (puede ser compartido, ej. "Chile-Argentina") |
| `altura_nivel_mar` | INTEGER | Altura del cráter sobre el nivel medio del mar (m) |
| `vaac` | VARCHAR | VAAC responsable |
| `nivel_alerta` | VARCHAR | Nivel de alerta (a completar en una etapa posterior) |
| `estado` | VARCHAR | Estado de actividad (a completar en una etapa posterior) |

`stg_calidad_aire_horaria`

| Columna | Tipo | Descripción |
|---|---|---|
| `dia` | DATE | Día procesado |
| `numero_volcan` | INTEGER | Volcán |
| `fecha_hora_utc` | VARCHAR | Hora en el formato original de la API (ej. "2026-12-08T13:00") |
| `sulphur_dioxide` | FLOAT | SO2 (µg/m³) |
| `dust` | FLOAT | Polvo (µg/m³) |
| `aerosol_optical_depth` | FLOAT | AOD (sin unidad) |
| `cargado_en` | TIMESTAMP | Momento de la carga |

`fact_calidad_aire_horaria`

| Columna | Tipo | Descripción |
|---|---|---|
| `numero_volcan` | INTEGER | Relación con `dim_volcan` |
| `fecha_hora_utc` | TIMESTAMP | Fecha y hora (UTC) |
| `sulphur_dioxide` | FLOAT | SO2 (µg/m³) |
| `dust` | FLOAT | Polvo (µg/m³) |
| `aerosol_optical_depth` | FLOAT | AOD (sin unidad) |
| `cargado_en` | TIMESTAMP | Momento de la carga |

`mart_volcan_diario`

| Columna | Tipo | Descripción |
|---|---|---|
| `dia` | DATE | Día |
| `numero_volcan` | INTEGER | Volcán |
| `nombre`, `pais` | VARCHAR | Datos del volcán, para consultar sin JOIN |
| `so2_max`, `so2_prom` | FLOAT | SO2 máximo y promedio del día (µg/m³) |
| `hora_so2_max` | TIMESTAMP | Primera hora (UTC) en que se alcanzó el SO2 máximo |
| `polvo_max`, `polvo_prom` | FLOAT | Polvo máximo y promedio del día (µg/m³) |
| `aod_max` | FLOAT | AOD máximo del día (sin unidad) |
| `cargado_en` | TIMESTAMP | Momento de la carga |

## 9- Calidad de datos

Los checks se encuentran en `dags/calidad.py` y se aplican en la tarea `validar`, antes de la carga en
`fact_`. Siguen las cuatro dimensiones de calidad de datos habituales:

| Dimensión | Check | Severidad |
|---|---|---|
| Completitud | Existencia de datos del día | Error |
| Completitud | 24 horas por volcán | Error |
| Completitud | Valores vacíos | Aviso |
| Unicidad | Sin filas repetidas (mismo volcán y misma hora) | Error |
| Validez | Horas correspondientes al día procesado | Error |
| Validez | Sin valores negativos | Error |
| Validez | Polvo superior a 1000 µg/m³ | Aviso |
| Integridad (control referencial) | Cada volcán existe en el catálogo | Error |


Ante un error, la tarea falla sin reintentos, ya que un nuevo intento no corrige datos erróneos, y no
se carga ningún dato. Los avisos se registran en el log y los datos se cargan igualmente, ya que
pueden ser reales. Tal es el caso del polvo extremo registrado en El Misti y Cerro Nicholson (1049
µg/m³ el 09/12/2026), ubicados en el desierto costero de Perú.

El módulo no depende de bases de datos ni de conexión a internet, lo que permite probarlo con 9 tests
automáticos (`tests/test_calidad.py`), que se ejecutan con `python -m pytest -v`.

**Tests de las transformaciones e integración continua**

Las transformaciones de la respuesta de Open-Meteo (conversión a filas por volcán y hora, y cálculo
del día que procesa cada ejecución) se encuentran en `dags/transformaciones.py` y cuentan con 5 tests
(`tests/test_transformaciones.py`). En total, el proyecto tiene 14 tests.

GitHub Actions (`.github/workflows/tests.yml`) ejecuta todos los tests en cada Pull Request y en cada
push a `main`. Los cambios se incorporan a `main` mediante Pull Requests con los tests en verde.

## 10- Consumo de los datos

El destinatario de la información en esta etapa es el pronosticador del VAAC Buenos Aires, que puede consultar el
data mart para conocer, por ejemplo, qué volcanes presentaron los valores de SO2 más altos del día.

El script `scripts/check_volcano_data.py` muestra:

1- La cantidad de filas por día en cada capa (`stg_`, `fact_` y `mart_`), lo que permite comprobar que la ingesta crece en forma diaria.

2- Los 10 volcanes con mayor SO2 máximo del último día, con la hora del máximo, el polvo y el AOD, leídos directamente del data mart.

Además, el script `scripts/grafico_so2.py` lee el data mart y genera un gráfico con la evolución
diaria del SO2 máximo de los volcanes elegidos (por defecto Ubinas y Sabancaya, dos volcanes activos
de Perú). La lista de volcanes se puede modificar al principio del script. El gráfico se guarda en
`docs/img/so2_diario_al_<último día>.png`: como el nombre lleva el último día con datos, cada día
nuevo genera un archivo nuevo y se conservan los anteriores, lo que permite comparar cómo crece la
ingesta (en otra etapa esto puede cambiar).

![SO2 máximo diario de Ubinas y Sabancaya, del 30/11 al 15/12](img/so2_diario_al_2026-12-15.png)

*Figura 2: SO2 máximo diario de Ubinas y Sabancaya según el modelo CAMS (Open-Meteo), a partir del
data mart `mart_volcan_diario`, con datos del 30/11 al 15/12/2026.*

Luego de la ejecución del 17/12, que procesó el 16/12, el script generó un nuevo gráfico sin modificar el
anterior, lo que permite comparar el crecimiento de la ingesta:

![SO2 máximo diario de Ubinas y Sabancaya, del 30/11 al 16/12](img/so2_diario_al_2026-12-16.png)

*Figura 3: SO2 máximo diario de Ubinas y Sabancaya, con datos del 30/11 al 16/12/2026.*

Al 17/12/2026, la base contiene los días del 30/11 al 16/12: 143 volcanes y 3432 filas por día en
`stg_` y en `fact_`, y 143 filas por día en `mart_`, con un total de 58.344 filas en `fact_`.

## 11- Decisiones

Para cada decisión se indica la opción elegida (en el título), las alternativas que se descartaron y por qué se eligió esa opción.

**Fuente de datos atmosféricos: Open-Meteo Air Quality (CAMS)**

- Alternativas descartadas: NOAA/CIMSS VOLCAT, SACS (ESA), NOAA READY (VOLCAT + HYSPLIT), NASA Worldview, Windy, Copernicus ADS (CAMS) y los avisos del VAAC Buenos Aires.
- Por qué se eligió esta opción: las alternativas ofrecen imágenes, mapas o alertas por evento, pero no una serie diaria tabular por volcán. Copernicus ADS ofrece los mismos datos CAMS, pero requiere registro y clave y su uso es más complejo. Open-Meteo es gratuito, no requiere clave, permite consultar varios volcanes a la vez y ofrece fechas pasadas (lo que posibilita el backfill).

**Catálogo: volcanes del VAAC Buenos Aires (143), de la planilla del Smithsonian GVP**

- Alternativa descartada: todos los volcanes de la planilla (1324).
- Por qué se eligió esta opción: el proyecto se orienta al área de responsabilidad del VAAC Buenos Aires. Se incluyen también el volcán submarino y las islas del Atlántico Sur.

**`numero_volcan` (código GVP) como clave**

- Alternativa descartada: el nombre del volcán.
- Por qué se eligió esta opción: es un identificador único y estándar, que permite cruzar los datos con otras fuentes.

**Catálogo en una base PostgreSQL auxiliar, copiado a Redshift como dimensión**

- Alternativa descartada: leer el CSV directamente desde el DAG.
- Por qué se eligió esta opción: la base auxiliar funciona como fuente operativa y editable (ej. para completar el nivel de alerta), mientras que Redshift se destina al análisis. El upsert del catálogo no modifica `nivel_alerta` ni `estado`, ya que pueden haberse completado manualmente.

**Enfoque ELT en capas, con prefijos en un único schema**

- Alternativas descartadas: ETL (transformar antes de cargar); un schema por capa.
- Por qué se eligió esta opción: se conserva el dato crudo, lo que permite reprocesar si cambian los criterios o las transformaciones sin volver a consultar la API, y la transformación se realiza con SQL en Redshift, que escala con el volumen. Los prefijos siguen la convención habitual de un data warehouse. El data mart se denominó `mart_volcan_diario`.

**Staging en archivos Parquet antes de Redshift**

- Alternativa descartada: cargar la respuesta de la API directamente en Redshift.
- Por qué se eligió esta opción: el archivo Parquet conserva el dato crudo de cada día fuera del warehouse, en un formato columnar, comprimido y con tipos de datos, y permite volver a cargar un día sin consultar nuevamente la API. Se guarda en una carpeta local montada en los contenedores; en un entorno productivo podría ubicarse en S3.

**Extracción incremental con `data_interval_end`**

- Alternativa descartada: calcular el día a partir de la fecha actual.
- Por qué se eligió esta opción: cada ejecución procesa sólo su ventana de datos, definida por Airflow, por lo que el backfill y el catchup procesan siempre el día correcto, aunque se ejecuten días después. El cálculo del día se ubica en una función aparte (`dags/transformaciones.py`) para poder probarlo con pytest.

**Tests e integración continua con GitHub Actions**

- Alternativa descartada: ejecutar los tests sólo en la PC.
- Por qué se eligió esta opción: en cada Pull Request, GitHub Actions ejecuta automáticamente los tests, y los cambios se incorporan a `main` sólo con los tests en verde. Los tests no necesitan Docker, Redshift ni internet, por lo que corren rápido.

**Esquema estrella**

- Alternativa descartada: una única tabla con los datos del volcán repetidos en cada fila.
- Por qué se eligió esta opción: evita repetir datos y permite sumar nuevas tablas de hechos unidas a la misma dimensión. El nivel de alerta, que cambia en el tiempo, se registraría en el futuro en una tabla histórica con fecha.

**Checks de calidad antes de la carga en `fact_`**

- Alternativa descartada: validar después de cargar.
- Por qué se eligió esta opción: los datos erróneos nunca llegan a las capas validadas. Los checks se ubican en un módulo aparte para poder probarlos con pytest. Los valores vacíos y el polvo extremo generan sólo un aviso, ya que pueden ser reales.

**Carga idempotente (DELETE + INSERT por día)**

- Alternativa descartada: insertar sin borrar.
- Por qué se eligió esta opción: permite volver a ejecutar un día sin duplicar filas. Siguiendo una práctica habitual, la dimensión, de 143 filas, se reemplaza completa en cada ejecución (carga full), mientras que los hechos, que crecen cada día, se cargan en forma incremental.

**`catchup=True` con `max_active_runs=1`**

- Alternativa descartada: `catchup=False` (configuración habitual en los ejemplos de Airflow).
- Por qué se eligió esta opción: la PC se apaga por la noche. Con esta configuración, Airflow completa los días faltantes de a uno y en orden; con `catchup=False` quedarían días sin datos. Es seguro gracias a la carga idempotente. Se comprobó en varias oportunidades, la última el 15/12/2026.

**Airflow 3 en Docker Compose con LocalExecutor**

- Alternativa descartada: CeleryExecutor u otros orquestadores.
- Por qué se eligió esta opción: es la generación actual de Airflow y el LocalExecutor resulta suficiente para la ejecución en una sola PC. Los reintentos (2 cada 5 minutos) permitieron completar las ejecuciones ante cortes de conexión, lo que se comprobó el 11/12/2026.

**Consultas a Open-Meteo en grupos de 50 volcanes**

- Alternativa descartada: una consulta por volcán (143 por día).
- Por qué se eligió esta opción: reduce la cantidad de llamadas a la API.

**Procesamiento batch diario y no streaming**

- Alternativa descartada: streaming o micro-batch.
- Por qué se eligió esta opción: los datos del modelo se publican en forma horaria y el pronosticador no actúa sobre ellos
segundo a segundo, por lo que un proceso batch diario resulta suficiente. A su vez, es la opción de
menor complejidad y costo.

**Airflow y Redshift, sin Spark ni Databricks**

- Alternativa descartada: un lakehouse como Databricks, o procesamiento distribuido con Spark.
- Por qué se eligió esta opción: el volumen diario (3432 filas) puede procesarse en una sola máquina. Se opta por empezar con una arquitectura simple y escalar cuando los datos lo requieran.

**Credenciales sólo en el archivo `.env`**

- Por qué se eligió esta opción: el archivo no se sube al repositorio (`.gitignore`); `.env.example` sirve como modelo.

## 12- Limitaciones

➢ Los datos corresponden a un modelo (CAMS) y no a mediciones de ceniza volcánica.

➢ La resolución del modelo es de unos 40 km, por lo que volcanes cercanos presentan valores idénticos (ej. El Misti y Cerro Nicholson; Sabancaya y Huambo).

➢ La elevación del modelo es mucho menor que la altura real del cráter, debido al relieve suavizado.

➢ La ejecución está pensada para una sola PC (LocalExecutor).

➢ Los archivos Parquet de staging se guardan en una carpeta local; en un entorno productivo convendría un almacenamiento de objetos como S3.

➢ La dimensión se reemplaza completa en cada ejecución; con un catálogo de mayor tamaño convendría una actualización incremental (upsert). Los hechos, en cambio, ya son incrementales.

➢ No se implementó la cuarentena de registros erróneos (separar los registros con errores en otra tabla para su revisión).

➢ No se implementaron controles de frescura (que el dato llegue a tiempo) ni de volumen (que la
cantidad de filas sea similar a la de días anteriores), habituales como parte de la
observabilidad de los datos.

➢ El puerto de Redshift (5439) puede estar bloqueado en redes institucionales, por lo que la ejecución debe realizarse desde otra red.

## 13- Próximos pasos y propuesta de evolución

El siguiente paso es incorporar el viento a la altura del cráter, para estimar hacia dónde se
desplazaría la pluma de ceniza volcánica. Más adelante se podrán sumar el estado y el nivel de alerta de cada volcán, y los
avisos de ceniza del VAAC Buenos Aires, con el objetivo de desarrollar un mapa con la ubicación de cada
volcán como herramienta para el SMN.
También podrán sumarse otros actores, no sólo el SMN, por ejemplo: Ministerio de Salud (¿Cómo afecta el SO2 a la salud de la población?)

**Modelo de datos propuesto**

Todas las tablas nuevas se unirían a `dim_volcan` por `numero_volcan`, de modo que el esquema estrella
crece sin modificar lo existente:

1- `fact_viento_horario` (Weather API de Open-Meteo): `numero_volcan`, `fecha_hora_utc`, `nivel_hpa`, `velocidad_viento` (km/h) y `direccion_viento` (grados). Se guardaría el perfil vertical, ya que la pluma suele elevarse por encima de la cumbre (ej. Puyehue-Cordón Caulle 2011, Calbuco 2015) y el viento cambia con la altura. Niveles de referencia: 850 hPa (aprox. 1,5 km), 700 hPa (aprox. FL100), 500 hPa (aprox. FL180), 300 hPa (aprox. FL300) y 250 hPa (aprox. FL340).

2- `fact_aviso_ceniza` (avisos VAA del VAAC Buenos Aires, por evento): `numero_volcan`, `fecha_hora_emision`, `tope_nube` (nivel de vuelo), `direccion_movimiento`, `velocidad_movimiento` y `texto_original` (dato crudo, en línea con el enfoque ELT).

3- `fact_alerta_volcan` (historial): `numero_volcan`, `fecha_desde`, `nivel_alerta`, `estado` y `fuente`.

**Algunas preguntas abiertas para relevar con el VAAC Buenos Aires**

➢ ¿Alcanza con el viento al nivel del cráter, o qué niveles consultan los pronosticadores ante un evento?

➢ ¿De dónde podrían obtenerse los avisos VAA (web del SMN, archivo histórico, servicio)?

➢ ¿Qué datos del aviso resultarían más útiles para un pronosticador?

➢ ¿Qué se espera de la visualización de los volcanes del VAAC Buenos Aires para uso interno del SMN?

➢ ¿Qué se espera de la visualización de los volcanes del VAAC Buenos Aires para uso de la población en general?

➢ ¿Qué datos podrían publicarse como datos abiertos, en el marco de la Ley 27.275 de Derecho de Acceso a la Información Pública?



## 14- Lista de acrónimos

- AOD: Aerosol Optical Depth (espesor óptico de aerosoles)
- CAMS: Copernicus Atmosphere Monitoring Service
- ELT: Extract, Load, Transform
- ETL: Extract, Transform, Load
- FL: Flight Level (nivel de vuelo)
- GVP: Global Volcanism Program (Smithsonian Institution)
- HOA: Hora Oficial Argentina (UTC−3)
- OACI: Organización de Aviación Civil Internacional
- SMN: Servicio Meteorológico Nacional
- SO2: dióxido de azufre
- UTC: Tiempo Universal Coordinado
- VAA: Volcanic Ash Advisory (aviso de ceniza volcánica)
- VAAC: Volcanic Ash Advisory Center (Centro de Avisos de Cenizas Volcánicas)
