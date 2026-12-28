from pyspark.sql import DataFrame, SparkSession, functions as F

from utils import read_csv, cast_columns, check_key, save_table

NUMBER_COLUMNS = [
    "product_name_length", "product_description_length", "product_photos_qty",
    "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm",
]


def transform_products(df: DataFrame, translation: DataFrame) -> DataFrame:
    df = (df
        .withColumnRenamed("product_name_lenght", "product_name_length")
        .withColumnRenamed("product_description_lenght", "product_description_length"))
    df = cast_columns(df, NUMBER_COLUMNS, "INT")

    return (df
        .join(F.broadcast(translation), "product_category_name", "left")
        .withColumn("product_category_name_english",
                    F.coalesce("product_category_name_english",
                               "product_category_name",
                               F.lit("unknown")))
        .withColumn("product_category_name",
                    F.coalesce("product_category_name", F.lit("unknown")))
        .withColumn("product_weight_g",
                    F.when(F.col("product_weight_g") != 0, F.col("product_weight_g")))
        .withColumn("product_volume_cm3",
                    F.col("product_length_cm") *
                    F.col("product_height_cm") *
                    F.col("product_width_cm")))


def run(spark: SparkSession) -> None:
    df = transform_products(
        read_csv(spark, "olist_products_dataset.csv"),
        read_csv(spark, "product_category_name_translation.csv"))
    check_key(df, ["product_id"], "products")
    save_table(df, "products")