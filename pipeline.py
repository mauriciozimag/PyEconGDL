"""Punto de entrada: coordina el ETL mensual consolidado de PyEconGDL."""
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from src.ingestion.extract import extract
from src.quality.validate import validate_input, validate_output
from src.transformations.enrich import PERIODO_BASE_DEFAULT, transform


INPUT_PATH = "data/processed/macro_finanzas_consolidado.parquet"
OUTPUT_PATH = "data/processed/macro_finanzas_enriquecido.parquet"
REPORT_PATH = "reports/ultima_ejecucion.json"


def save_report(
    status,
    input_rows=None,
    output_rows=None,
    periodo_base=PERIODO_BASE_DEFAULT,
    error=None,
    report_path=REPORT_PATH,
):
    """Guarda evidencia mínima de la ejecución incluso si una etapa falla."""
    report = {
        "fecha_utc": datetime.now(timezone.utc).isoformat(),
        "estado": status,
        "periodo_base_inpc": periodo_base,
        "registros_entrada": input_rows,
        "registros_salida": output_rows,
        "error": str(error) if error is not None else None,
    }
    destination = Path(report_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(report, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return report


def load(df, output_path):
    """Publica el dataset enriquecido en formato Parquet; overwrite no es transaccional."""
    print(f"[LOAD] Guardando resultado Parquet en {output_path}")
    destination = Path(output_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(str(destination))


def run_pipeline(
    spark,
    input_path=INPUT_PATH,
    output_path=OUTPUT_PATH,
    report_path=REPORT_PATH,
    periodo_base=PERIODO_BASE_DEFAULT,
):
    """Coordina etapas y detiene la publicación si falla una validación."""
    if Path(input_path).resolve() == Path(output_path).resolve():
        raise ValueError("Entrada y salida deben tener rutas distintas")

    input_rows = None
    output_rows = None
    spark.sparkContext.setJobGroup(
        "PYECONGDL_PIPELINE",
        "Pipeline mensual consolidado y enriquecido de PyEconGDL",
    )
    print("=== INICIO DEL PIPELINE PyEconGDL ===")
    try:
        df = extract(spark, input_path)
        input_rows = validate_input(df)
        print(f"[VALIDATE] Entrada correcta: {input_rows} registros")

        result = transform(df, periodo_base=periodo_base)
        output_rows = validate_output(result, input_rows)
        print(f"[VALIDATE] Salida correcta: {output_rows} registros")

        load(result, output_path)
        save_report(
            "OK",
            input_rows=input_rows,
            output_rows=output_rows,
            periodo_base=periodo_base,
            report_path=report_path,
        )
        print(f"[OK] Resultado: {output_path}")
        print("=== FIN DEL PIPELINE PyEconGDL ===")
        return result
    except Exception as exc:
        save_report(
            "ERROR",
            input_rows=input_rows,
            output_rows=output_rows,
            periodo_base=periodo_base,
            error=exc,
            report_path=report_path,
        )
        print(f"[ERROR] {type(exc).__name__}: {exc}")
        raise
    finally:
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
        spark.sparkContext.setLocalProperty("spark.job.description", None)


def main():
    spark = (
        SparkSession.builder
        .appName("PyEconGDL_Pipeline_Economico")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    try:
        run_pipeline(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()