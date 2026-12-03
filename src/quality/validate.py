"""Validaciones de calidad del conjunto mensual consolidado y su enriquecimiento."""
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType

REQUIRED = (
    "CICLO",
    "DEUDA",
    "INGRESO PUBLICO",
    "GASTO PUBLICO",
    "MONTO_IGAE_TOTAL",
    "TIIE",
    "VALOR_INPC",
)

NUMERIC_COLS = (
    "DEUDA",
    "INGRESO PUBLICO",
    "GASTO PUBLICO",
    "MONTO_IGAE_TOTAL",
    "TIIE",
    "VALOR_INPC",
)

DEFAULT_ENRICHED_COLS = (
    "DEUDA_REAL",
    "INGRESO_PUBLICO_REAL",
    "GASTO_PUBLICO_REAL",
    "BRECHA_FISCAL_NOMINAL",
    "BRECHA_FISCAL_REAL",
)


def has_rows(df):
    """Verifica de forma ligera si el DataFrame contiene al menos una fila."""
    return df.limit(1).count() > 0


def validate_input(df):
    """Valida columnas obligatorias, tipos numéricos, formato CICLO, nulos y duplicados."""
    print("[VALIDATE] Revisando entrada consolidada")

    missing = sorted(set(REQUIRED) - set(df.columns))
    if missing:
        raise ValueError(f"Faltan columnas obligatorias en la entrada: {missing}")

    if not has_rows(df):
        raise ValueError("El dataset de entrada está vacío")

    for col_name in NUMERIC_COLS:
        if not isinstance(df.schema[col_name].dataType, NumericType):
            raise ValueError(f"La columna '{col_name}' debe ser numérica")

    ciclo_invalido = (
        df.filter(
            F.col("CICLO").isNull()
            | (~F.col("CICLO").cast("string").rlike(r"^\d{4}-(0[1-9]|1[0-2])$"))
        )
        .limit(1)
        .count()
    )
    if ciclo_invalido:
        raise ValueError("La columna CICLO contiene nulos o valores fuera del formato YYYY-MM")

    condicion_nulos = None
    for col_name in NUMERIC_COLS:
        expr = F.col(col_name).isNull() | F.isnan(F.col(col_name))
        condicion_nulos = expr if condicion_nulos is None else (condicion_nulos | expr)

    if df.filter(condicion_nulos).limit(1).count():
        raise ValueError("Existen valores nulos o NaN en las columnas numéricas de entrada")

    if df.filter((F.col("VALOR_INPC") <= 0) | (F.col("MONTO_IGAE_TOTAL") <= 0)).limit(1).count():
        raise ValueError("VALOR_INPC y MONTO_IGAE_TOTAL deben ser estrictamente positivos")

    duplicados = (
        df.groupBy("CICLO")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicados:
        raise ValueError("Existen valores duplicados en la columna CICLO")

    return df.count()


def validate_output(df, expected_rows, enriched_cols=None):
    """Valida conteo de filas, unicidad por CICLO y columnas enriquecidas sin nulos."""
    print("[VALIDATE] Revisando salida enriquecida")

    actual = df.count()
    if actual != expected_rows:
        raise ValueError(f"Cambió el número de filas tras transformar: {expected_rows} -> {actual}")

    duplicados_salida = (
        df.groupBy("CICLO")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicados_salida:
        raise ValueError("La salida enriquecida contiene periodos CICLO duplicados")

    cols_a_revisar = list(enriched_cols) if enriched_cols is not None else list(DEFAULT_ENRICHED_COLS)
    faltantes_salida = sorted(set(cols_a_revisar) - set(df.columns))
    if faltantes_salida:
        raise ValueError(f"Faltan columnas enriquecidas esperadas: {faltantes_salida}")

    if cols_a_revisar:
        condicion_nulos = None
        for col_name in cols_a_revisar:
            expr = F.col(col_name).isNull() | F.isnan(F.col(col_name))
            condicion_nulos = expr if condicion_nulos is None else (condicion_nulos | expr)

        if df.filter(condicion_nulos).limit(1).count():
            raise ValueError(
                f"El enriquecimiento produjo nulos inesperados en: {cols_a_revisar}"
            )

    return actual