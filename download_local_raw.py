# ******************************************************************************
# SCRIPT: download_local_raw.py
# DESCRIPCION: Descarga en tu PC los 11 archivos oficiales de NYC TLC, 6 archivos
#              problematicos de apache/parquet-testing (bad_data/) y 1 archivo
#              vacio de prueba (0 bytes), ya organizados exactamente dentro de
#              data/raw/ listos para subir al Volume de Databricks.
# ******************************************************************************

# ==============================================================================
# IMPORTACION DE LIBRERIAS (ESTANDAR DE PYTHON, NO REQUIERE PIP INSTALL)
# ==============================================================================
import json               # Lee la lista de archivos devuelta por la API de GitHub.
import shutil             # Copia el flujo HTTP directamente al disco por bloques sin saturar RAM.
import urllib.request     # Descarga archivos y consulta la API de GitHub via HTTPS.
from pathlib import Path  # Crea carpetas y maneja rutas multiplataforma en Windows.

BASE_RAW = Path("data/raw")
NYC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
GITHUB_BAD_DATA_API = "https://api.github.com/repos/apache/parquet-testing/contents/bad_data"

NYC_FILES = [
    # 8 archivos Yellow (2023 + historicos 2020-2022 exigidos en el PDF)
    ("yellow", 2023, 1, "yellow_tripdata_2023-01.parquet"),
    ("yellow", 2023, 2, "yellow_tripdata_2023-02.parquet"),
    ("yellow", 2023, 3, "yellow_tripdata_2023-03.parquet"),
    ("yellow", 2023, 4, "yellow_tripdata_2023-04.parquet"),
    ("yellow", 2022, 1, "yellow_tripdata_2022-01.parquet"),
    ("yellow", 2022, 2, "yellow_tripdata_2022-02.parquet"),
    ("yellow", 2021, 1, "yellow_tripdata_2021-01.parquet"),
    ("yellow", 2020, 1, "yellow_tripdata_2020-01.parquet"),
    # 2 archivos Green
    ("green", 2023, 1, "green_tripdata_2023-01.parquet"),
    ("green", 2023, 2, "green_tripdata_2023-02.parquet"),
    # 1 archivo FHVHV
    ("fhvhv", 2023, 1, "fhvhv_tripdata_2023-01.parquet"),
]


# ******************************************************************************
# FUNCION: download_file
# QUE HACE: Descarga un archivo desde una URL hacia target_path por streaming.
#           Si ya existe y pesa mas de 0 bytes, lo omite (idempotente).
# ******************************************************************************
def download_file(url: str, target_path: Path) -> None:
    if target_path.exists() and target_path.stat().st_size > 0:
        print(f"  [OMITIDO]    {target_path.name} (ya existe)")
        return

    target_path.parent.mkdir(parents=True, exist_ok=True)
    req = urllib.request.Request(url, headers={"User-Agent": "etl-downloader/1.0"})
    print(f"  [DESCARGANDO] {target_path.name} ...", end=" ", flush=True)
    with urllib.request.urlopen(req, timeout=120) as resp, target_path.open("wb") as out:
        shutil.copyfileobj(resp, out)
    size_mb = target_path.stat().st_size / (1024 * 1024)
    print(f"OK ({size_mb:.2f} MB)")
# ******************************************************************************


# ******************************************************************************
# FUNCION: main
# QUE HACE: Ejecuta la descarga de los 11 archivos NYC TLC, 6 archivos corruptos
#           de apache/parquet-testing y crea el archivo vacio de 0 bytes.
# ******************************************************************************
def main() -> None:
    print("=== 1. Descargando 11 archivos oficiales NYC TLC ===")
    for service, year, month, filename in NYC_FILES:
        url = f"{NYC_BASE_URL}/{filename}"
        target = BASE_RAW / service / f"year={year}" / f"month={month:02d}" / filename
        download_file(url, target)

    print("\n=== 2. Descargando 6 archivos danados de Apache Parquet Testing ===")
    bad_dir = BASE_RAW / "bad_parquet"
    bad_dir.mkdir(parents=True, exist_ok=True)
    req = urllib.request.Request(
        GITHUB_BAD_DATA_API, headers={"User-Agent": "etl-downloader/1.0"}
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        entries = json.loads(resp.read().decode("utf-8"))

    bad_files = [
        e for e in entries if e.get("type") == "file" and e.get("name", "").endswith(".parquet")
    ][:6]

    for entry in bad_files:
        download_file(entry["download_url"], bad_dir / entry["name"])

    print("\n=== 3. Creando archivo vacio de prueba (0 bytes - Regla E02) ===")
    empty_file = bad_dir / "empty_zero_bytes_test.parquet"
    if not empty_file.exists():
        empty_file.touch()
        print(f"  [CREADO]     {empty_file.name} (0 bytes)")
    else:
        print(f"  [OMITIDO]    {empty_file.name} (ya existe)")

    total = len(list(BASE_RAW.rglob("*.parquet")))
    print(f"\nLISTO: {total} archivos .parquet organizados en {BASE_RAW.resolve()}")
# ******************************************************************************


if __name__ == "__main__":
    main()