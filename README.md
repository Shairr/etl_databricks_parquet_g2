GRUPO 2 
Farid Hinojoza, Denilson Celi, Diego Alcaciega y José María Sandoval

Pasos para replicar en Databricks el proyecto

----------------------------------------------------------------------
PASO 1: CREAR TOKEN EN GITHUB (PARA VINCULAR CON DATABRICKS)
----------------------------------------------------------------------
1. Entra a GitHub y haz clic en tu foto de perfil (arriba a la derecha) -> Settings.
2. En el menu izquierdo baja hasta Developer settings -> Personal access tokens -> Tokens (classic).
3. Clic en "Generate new token (classic)".
4. Ponle un nombre (ej: databricks-etl), marca la casilla "repo" y haz clic en "Generate token".
5. Copia y guarda ese codigo (empieza con ghp_...).

----------------------------------------------------------------------
PASO 2: VINCULAR GITHUB EN TU CUENTA DE DATABRICKS
----------------------------------------------------------------------
1. Inicia sesion en tu cuenta de Databricks Free Edition.
2. Clic en tu perfil (circulo con tu inicial, arriba a la derecha) -> Settings -> Linked accounts -> Git integration.
3. En Git provider elige "GitHub", escribe tu usuario de GitHub y pega el Token del Paso 1.
4. Haz clic en Save.

----------------------------------------------------------------------
PASO 3: CLONAR EL REPOSITORIO EN DATABRICKS (GIT FOLDER)
----------------------------------------------------------------------
1. En el menu izquierdo ve a: Workspace -> Users -> <tu_correo>.
2. Haz clic en Create -> Git folder.
3. En "Git repository URL" pega:
   https://github.com/Shairr/etl_databricks_parquet_g2.git
4. Haz clic en "Create Git folder". Ya veras las carpetas config/, metadata/, notebooks/ y src/.

----------------------------------------------------------------------
PASO 4: CREAR EL ESQUEMA Y EL VOLUME (USAR EXACTAMENTE ESTOS NOMBRES)
----------------------------------------------------------------------
1. En el menu izquierdo abre "SQL Editor".
2. Pega y ejecuta estas dos lineas:

   CREATE SCHEMA IF NOT EXISTS workspace.nyc_taxi_etl;
   CREATE VOLUME IF NOT EXISTS workspace.nyc_taxi_etl.etl_data;

(Es importante respetar exactamente estos nombres para que config/etl_config.yaml funcione sin cambiar nada).

----------------------------------------------------------------------
PASO 5: SUBIR LOS ARCHIVOS CRUDOS (raw/) AL VOLUME
----------------------------------------------------------------------
1. Consigue la carpeta data/raw/ (te la paso por Drive/USB o la descargas en tu PC corriendo: python download_local_raw.py).
2. En Databricks ve al menu izquierdo: Catalog -> workspace -> nyc_taxi_etl -> Volumes -> etl_data.
3. Haz clic en "Upload to this volume" y sube la carpeta raw/ conservando las subcarpetas internas:
   - raw/yellow/year=YYYY/month=MM/*.parquet
   - raw/green/year=2023/month=MM/*.parquet
   - raw/fhvhv/year=2023/month=01/*.parquet
   - raw/bad_parquet/*.parquet

----------------------------------------------------------------------
PASO 6: EJECUTAR FASES 1 Y 2 PARA GENERAR LAS TABLAS DELTA
----------------------------------------------------------------------
1. Abre: Workspace -> etl_databricks_parquet_g2 -> notebooks -> 01_extraccion.ipynb
   Haz clic en "Run all" y verifica que salga: FASE 1 APROBADA.
2. Abre: notebooks -> 02_diagnostico_reconstruccion
   Haz clic en "Run all" y verifica que salga: FASE 2 APROBADA.
3. Verifica en Catalog -> workspace -> nyc_taxi_etl -> Tables que ya tengas:
   - audit_file_inventory
   - audit_schema_diagnosis
   - bronze_trips_reconstructed

----------------------------------------------------------------------
PASO 7: REGLAS PARA TRABAJAR EN EQUIPO SIN PISAR CAMBIOS
----------------------------------------------------------------------
1. Antes de editar codigo: en Databricks haz clic en el boton "main" (arriba a la izquierda) -> Pull -> Create branch (ej: fase-3-danados o fase-4-transformacion).
2. No edites directamente sobre main si alguien mas esta trabajando.
3. Cuando termines tu parte: haz clic en el nombre de tu rama -> escribe un mensaje corto -> Commit & Push.
4. En GitHub abrimos un Pull Request de tu rama hacia main, hacemos Merge, y luego ambos hacemos Pull en Databricks sobre main para quedar sincronizados.
