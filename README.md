# Pipeline ETL Lakehouse sobre archivos Parquet de NYC TLC

**Proyecto II Parcial · Modelado Avanzado de Base de Datos · Grupo 02**
Farid Hinojoza, Denilson Celi, Diego Alcaciega y José María Sandoval

Pipeline ETL construido con PySpark en Databricks. Procesa 18 archivos Parquet (11 de viajes de taxi de NYC TLC, 6 dañados de Apache Parquet Testing y 1 vacío de control) y los lleva por siete fases hasta tablas Delta Lake validadas y consultables con SQL.

| Fase | Qué hace | Notebook | Responsable |
|---|---|---|---|
| 1 | Extracción e inventario técnico de archivos | `01_extraccion` | Denilson Celi |
| 2 | Diagnóstico de esquema y homologación | `02_diagnostico_reconstruccion` | Denilson Celi |
| 3 | Clasificación de archivos dañados y reconstrucción en bronze | `02_diagnostico_reconstruccion` | Farid Hinojoza |
| 4 | Transformaciones y campos derivados | `03_transformacion_validacion` | Farid Hinojoza |
| 5 | Reglas de calidad y separación de rechazados | `03_transformacion_validacion` | Diego Alcaciega |
| 6 | Capa gold analítica | `04_carga_base_datos` | Diego Alcaciega |
| 7 | Carga y verificación en Delta Lake | `04_carga_base_datos` | José María Sandoval |

## Estructura del repositorio

```
config/etl_config.yaml        Catálogo, esquema, Volume, tablas, archivos y umbrales
metadata/                     Contratos JSON: esquemas esperados, esquema canónico y reglas de negocio
src/                          Lógica del pipeline (utils, extract, schema_recovery,
                              transformations, quality_rules, load)
notebooks/                    01 a 04: orquestan cada fase y verifican sus resultados
                              05: reporte de calidad y conclusiones (solo lectura)
download_local_raw.py         Descarga local de los 18 archivos de entrada
```

## Requisitos

- Una cuenta de Databricks (sirve la Free Edition, con cómputo Serverless).
- Python 3 en tu computador, solo para descargar los archivos de entrada. El script usa únicamente la biblioteca estándar.
- Unos 800 MB de espacio libre para los archivos Parquet.

## Cómo replicar el proyecto en cualquier workspace

### Paso 1. Clonar el repositorio en Databricks

El repositorio es público, así que para clonarlo no hace falta token.

1. En el menú izquierdo ve a **Workspace → Users → `<tu_correo>`**.
2. Haz clic en **Create → Git folder**.
3. En *Git repository URL* pega `https://github.com/Shairr/etl_databricks_parquet_g2.git` y elige **GitHub** como proveedor.
4. Haz clic en **Create Git folder**. Verás las carpetas `config/`, `metadata/`, `notebooks/` y `src/`.

Los notebooks ubican el código de forma relativa a su propia carpeta, así que funcionan en cualquier usuario o ruta del workspace.

### Paso 2. Crear el esquema y el Volume

Abre el **SQL Editor** y ejecuta:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.nyc_taxi_etl;
CREATE VOLUME IF NOT EXISTS workspace.nyc_taxi_etl.etl_data;
```

Usa exactamente estos nombres: son los que espera `config/etl_config.yaml`. Si tu workspace usa otro catálogo, cambia `databricks.catalog` y `databricks.volume_base_path` en ese archivo.

### Paso 3. Descargar los archivos de entrada en tu computador

Databricks Serverless no tiene salida a internet, por eso los archivos se descargan localmente y luego se suben. En tu computador, dentro de una copia del repositorio:

```bash
python download_local_raw.py
```

Se crea la carpeta `data/raw/` con esta estructura:

```
raw/yellow/year=YYYY/month=MM/*.parquet     8 archivos (2020-01, 2021-01, 2022-01/02, 2023-01 a 04)
raw/green/year=2023/month=MM/*.parquet      2 archivos
raw/fhvhv/year=2023/month=01/*.parquet      1 archivo (unos 450 MB)
raw/bad_parquet/*.parquet                   6 dañados + 1 vacío de control
```

Comprueba que `fhvhv_tripdata_2023-01.parquet` pese unos 450 MB. Si la descarga se cortó, el archivo queda incompleto y Spark falla con `CANNOT_READ_FILE_FOOTER`. Como el script omite los archivos que ya existen, borra el archivo incompleto y vuelve a ejecutarlo.

### Paso 4. Subir la carpeta raw/ al Volume

1. Ve a **Catalog → workspace → nyc_taxi_etl → Volumes → etl_data**.
2. Crea la carpeta `raw` y, dentro, las mismas subcarpetas del paso 3 (por ejemplo `raw/yellow/year=2023/month=01`).
3. Entra a cada carpeta y usa **Upload to this volume** para subir sus archivos.

La ruta final de cada archivo debe quedar así, por ejemplo:
`/Volumes/workspace/nyc_taxi_etl/etl_data/raw/yellow/year=2023/month=01/yellow_tripdata_2023-01.parquet`

El servicio, el año y el mes se leen de la ruta, así que respetar las carpetas es obligatorio.

### Paso 5. Ejecutar los notebooks en orden

Abre cada notebook de `notebooks/`, conéctalo al cómputo **Serverless** y haz clic en **Run all**. Cada notebook termina con controles automáticos: si algo no cuadra, se detiene con un error.

| Orden | Notebook | Debe mostrar | Tablas que crea |
|---|---|---|---|
| 1 | `01_extraccion` | `FASE 1 APROBADA` | `audit_file_inventory` |
| 2 | `02_diagnostico_reconstruccion` | `FASE 2 APROBADA` y `FASE 3 APROBADA` | `audit_schema_diagnosis`, `bronze_trips_reconstructed` |
| 3 | `03_transformacion_validacion` | `FASE 4 APROBADA` y `FASE 5 APROBADA` | `silver_trips_transformed`, `quarantine_transform_rejected`, `silver_trips_validated`, `quality_rejected_records`, `quality_metrics_summary` |
| 4 | `04_carga_base_datos` | Fases 6 y 7 con las 6 tablas en `LOADED_OK` | `gold_trips_clean`, `gold_daily_revenue`, `gold_location_performance`, `audit_load_verification` |
| 5 | `05_reporte_calidad_conclusiones` | `REPORTE APROBADO` | Ninguna: solo lee las anteriores |

Al terminar, **Catalog → workspace → nyc_taxi_etl → Tables** debe mostrar 12 tablas. Los reportes de cuarentena y los manifiestos JSON de cada corrida quedan en las carpetas `quarantine/` y `audit/` del Volume.

### Resultados esperados

Si todo salió bien, deberías obtener las mismas cifras de nuestra corrida:

| Indicador | Valor |
|---|---|
| Archivos inventariados | 18 (13 legibles, 1 vacío, 4 corruptos) |
| Archivos recuperados en bronze / en cuarentena | 11 / 7 |
| Viajes en bronze | 44,502,927 |
| Viajes válidos en `gold_trips_clean` | 43,892,885 |
| Registros rechazados con su causa | 610,042 |
| Calidad global | 98.63 % |

El pipeline es idempotente: si vuelves a ejecutar cualquier notebook, las tablas no se duplican y las cifras se mantienen.

## Trabajo en equipo con Git

Para modificar el código sin pisar cambios de otros integrantes:

1. Antes de editar, haz clic en el botón de la rama (**main**, arriba a la izquierda) → **Pull** → **Create branch** (por ejemplo `fase-4-transformacion`).
2. No edites directamente sobre `main` si alguien más está trabajando.
3. Al terminar, haz clic en el nombre de tu rama, escribe un mensaje corto y haz **Commit & Push**.
4. En GitHub abre un Pull Request de tu rama hacia `main` y haz Merge. Luego cada integrante hace **Pull** sobre `main` en Databricks.

Para hacer push desde Databricks sí necesitas vincular tu cuenta de GitHub:

1. En GitHub: **Settings → Developer settings → Personal access tokens → Tokens (classic) → Generate new token (classic)**, con el permiso `repo`. Copia el token (empieza con `ghp_`).
2. En Databricks: tu perfil → **Settings → Linked accounts → Git integration**. Elige **GitHub**, escribe tu usuario, pega el token y haz clic en **Save**.

No compartas ese token ni lo subas al repositorio.

