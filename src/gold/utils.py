from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window

SILVER_SCHEMA = "workspace.silver"
GOLD_SCHEMA = "workspace.gold"


def read_silver(spark: SparkSession, table_name: str) -> DataFrame:
    return spark.table(f"{SILVER_SCHEMA}.{table_name}")


def read_gold(spark: SparkSession, table_name: str) -> DataFrame:
    return spark.table(f"{GOLD_SCHEMA}.{table_name}")


def save_gold(df: DataFrame, table_name: str) -> None:
    (df.write
       .mode("overwrite")
       .option("overwriteSchema", True)
       .saveAsTable(f"{GOLD_SCHEMA}.{table_name}"))


def check_key(df: DataFrame, keys: list, table_name: str) -> None:
    duplicates = df.groupBy(*keys).count().filter("count > 1").count()
    nulls = df.filter(" OR ".join(f"{k} IS NULL" for k in keys)).count()
    print(f"{table_name}: duplicate keys = {duplicates}, null keys = {nulls}")


def add_surrogate_key(df: DataFrame, natural_key: str, key_name: str) -> DataFrame:
    """Number the rows 1, 2, 3... and add an 'unknown' row with key -1."""
    keyed = df.withColumn(key_name, F.row_number().over(Window.orderBy(natural_key)))
    keyed = keyed.select(key_name, *df.columns)

    unknown = df.sparkSession.range(1).select(
        F.lit(-1).alias(key_name),
        *[F.lit(None).cast(f.dataType).alias(f.name) for f in df.schema.fields])

    return keyed.unionByName(unknown)


def date_key(col_name: str):
    """2018-03-25 becomes 20180325. A missing date becomes -1."""
    return F.coalesce(F.date_format(col_name, "yyyyMMdd").cast("int"), F.lit(-1))


def time_between(start: str, end: str, seconds_per_unit: int):
    seconds = F.unix_timestamp(end) - F.unix_timestamp(start)
    return F.round(seconds / seconds_per_unit, 2)


def order_keys(spark: SparkSession) -> DataFrame:
    """Customer, geography and date keys for each order. Used by all facts."""
    orders = read_silver(spark, "orders").select(
        "order_id", "customer_id", "order_purchase_timestamp")
    customers = read_silver(spark, "customers").select(
        "customer_id", "customer_unique_id", "customer_zip_code_prefix")
    dim_customer = read_gold(spark, "dim_customer").select(
        "customer_key", "customer_unique_id")
    dim_geography = read_gold(spark, "dim_geography").select(
        "geography_key",
        F.col("geolocation_zip_code_prefix").alias("customer_zip_code_prefix"))

    return (orders
        .join(customers, "customer_id", "left")
        .join(dim_customer, "customer_unique_id", "left")
        .join(dim_geography, "customer_zip_code_prefix", "left")
        .select(
            "order_id",
            F.coalesce("customer_key", F.lit(-1)).alias("customer_key"),
            F.coalesce("geography_key", F.lit(-1)).alias("geography_key"),
            date_key("order_purchase_timestamp").alias("order_date_key")))