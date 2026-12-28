from pyspark.sql import SparkSession

from utils import read_silver, add_surrogate_key, check_key, save_gold


def run(spark: SparkSession) -> None:
    df = add_surrogate_key(read_silver(spark, "geolocation"),
                           "geolocation_zip_code_prefix", "geography_key")
    check_key(df, ["geography_key"], "dim_geography")
    save_gold(df, "dim_geography")