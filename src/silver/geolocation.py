from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window

from utils import (read_csv, cast_columns, clean_city, clean_state,
                   check_key, save_table)

ZIP = "geolocation_zip_code_prefix"


def transform_geolocation(df: DataFrame) -> DataFrame:
    df = cast_columns(df.dropDuplicates(),
                      ["geolocation_lat", "geolocation_lng"], "DOUBLE")
    df = (df
        .withColumn("geolocation_city", clean_city("geolocation_city"))
        .withColumn("geolocation_state", clean_state("geolocation_state"))
        # Keep only points inside Brazil (approximate rectangle)
        .filter(F.col("geolocation_lat").between(-33.75, 5.27) &
                F.col("geolocation_lng").between(-73.99, -34.79)))

    coordinates = df.groupBy(ZIP).agg(
        F.median("geolocation_lat").alias("geolocation_lat"),
        F.median("geolocation_lng").alias("geolocation_lng"))

    rank_window = Window.partitionBy(ZIP).orderBy(
        F.desc("count"), "geolocation_city", "geolocation_state")

    common_city = (df
        .groupBy(ZIP, "geolocation_city", "geolocation_state")
        .count()
        .withColumn("rn", F.row_number().over(rank_window))
        .filter("rn = 1")
        .drop("rn", "count"))

    return coordinates.join(common_city, ZIP, "inner")


def run(spark: SparkSession) -> None:
    df = transform_geolocation(read_csv(spark, "olist_geolocation_dataset.csv"))
    check_key(df, [ZIP], "geolocation")
    save_table(df, "geolocation")