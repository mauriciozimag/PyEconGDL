"""Lectura del dataset mensual consolidado de PyEconGDL."""
from pathlib import Path


def extract(spark, input_path):
    """Lee el archivo Parquet consolidado y falla con mensaje claro si no existe."""
    path = Path(input_path)
    if not path.exists():
        raise FileNotFoundError(
            f"No existe la entrada: {input_path}. "
            "Ejecuta primero el notebook de integración para generar "
            "'data/processed/macro_finanzas_consolidado.parquet'."
        )
    print(f"[EXTRACT] Leyendo {input_path}")
    return spark.read.parquet(str(path))