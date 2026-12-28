from pyspark.sql import DataFrame, SparkSession, functions as F

RAW_PATH = "/Volumes/workspace/sales/landing/archive (1)"
TARGET_SCHEMA = "workspace.silver"


def read_csv(spark: SparkSession, file_name: str) -> DataFrame:
    """Read the bronze table that was loaded from this file."""
    table = file_name.removesuffix(".csv")
    return (spark.table(f"workspace.bronze.{table}")
            .drop("source_file", "loaded_at"))

def cast_columns(df: DataFrame, columns: list, data_type: str) -> DataFrame:
    """Change the data type. Bad values become null instead of failing."""
    for c in columns:
        df = df.withColumn(c, F.expr(f"try_cast({c} AS {data_type})"))
    return df


def clean_city(col_name: str):
    """Lowercase, remove accents, remove extra spaces."""
    city = F.lower(F.col(col_name))
    city = F.translate(city, "áàâãäéèêëíìîïóòôõöúùûüçñ",
                             "aaaaaeeeeiiiiooooouuuucn")
    return F.trim(F.regexp_replace(city, r"\s+", " "))


def clean_state(col_name: str):
    return F.upper(F.trim(F.col(col_name)))


def save_table(df: DataFrame, table_name: str) -> None:
    (df.write
       .mode("overwrite")
       .option("overwriteSchema", True)
       .saveAsTable(f"{TARGET_SCHEMA}.{table_name}"))


def check_key(df: DataFrame, keys: list, table_name: str) -> None:
    """Report how many key values are repeated or empty."""
    duplicates = df.groupBy(*keys).count().filter("count > 1").count()
    nulls = df.filter(" OR ".join(f"{k} IS NULL" for k in keys)).count()
    print(f"{table_name}: duplicate keys = {duplicates}, null keys = {nulls}")


def check_orphans(child: DataFrame, parent: DataFrame, key: str, label: str) -> None:
    """Count child rows whose key does not exist in the parent table."""
    orphans = child.join(parent, on=key, how="left_anti").count()
    print(f"{label}: orphan rows = {orphans}")