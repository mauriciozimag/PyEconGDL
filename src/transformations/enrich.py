"""Enriquecimiento analítico del dataset consolidado sin alterar su granularidad."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

PERIODO_BASE_DEFAULT = "2025-12"


def ciclo_to_date(col_name="CICLO"):
    """Convierte CICLO ('YYYY-MM') en fecha tipo Date (primer día del mes)."""
    return F.to_date(F.concat(F.col(col_name), F.lit("-01")), "yyyy-MM-dd")


def transform(df, periodo_base=PERIODO_BASE_DEFAULT):
    """
    Enriquece el dataset consolidado:
    - Deflacta DEUDA, INGRESO PUBLICO y GASTO PUBLICO a precios de `periodo_base`.
    - Calcula brecha fiscal (Ingreso - Gasto) nominal y real.
    - Calcula inflación interanual (INPC).
    """
    print(f"[TRANSFORM] Enriqueciendo series macroeconómicas (base INPC: {periodo_base})")

    fila_base = (
        df.filter(F.col("CICLO") == periodo_base)
        .select("VALOR_INPC")
        .collect()
    )
    if len(fila_base) != 1:
        raise ValueError(
            f"El periodo base '{periodo_base}' no existe o no es único en VALOR_INPC."
        )
    inpc_base = float(fila_base[0]["VALOR_INPC"])

    ordered = Window.orderBy("_FECHA_MES")
    factor_deflactor = F.lit(inpc_base) / F.col("VALOR_INPC")

    enriquecido = (
        df.withColumn("_FECHA_MES", ciclo_to_date("CICLO"))
        .withColumn("DEUDA_REAL", F.col("DEUDA") * factor_deflactor)
        .withColumn("INGRESO_PUBLICO_REAL", F.col("INGRESO PUBLICO") * factor_deflactor)
        .withColumn("GASTO_PUBLICO_REAL", F.col("GASTO PUBLICO") * factor_deflactor)
        .withColumn("BRECHA_FISCAL_NOMINAL", F.col("INGRESO PUBLICO") - F.col("GASTO PUBLICO"))
        .withColumn("BRECHA_FISCAL_REAL", F.col("INGRESO_PUBLICO_REAL") - F.col("GASTO_PUBLICO_REAL"))
        .withColumn("_INPC_LAG12", F.lag("VALOR_INPC", 12).over(ordered))
        .withColumn(
            "INFLACION_ANUAL_PCT",
            ((F.col("VALOR_INPC") / F.col("_INPC_LAG12")) - F.lit(1.0)) * F.lit(100.0),
        )
        .drop("_FECHA_MES", "_INPC_LAG12")
        .orderBy("CICLO")
    )

    return enriquecido