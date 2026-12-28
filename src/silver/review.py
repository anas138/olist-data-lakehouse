from pyspark.sql import DataFrame, SparkSession, functions as F

from utils import read_csv, cast_columns, check_key, save_table


def transform_reviews(df: DataFrame) -> DataFrame:
    # Clean line breaks, then turn empty text into null
    for c in ["review_comment_title", "review_comment_message"]:
        df = (df
            .withColumn(c, F.trim(F.regexp_replace(F.col(c), r"[\r\n]+", " ")))
            .withColumn(c, F.when(F.col(c) != "", F.col(c))))

    df = cast_columns(df, ["review_score"], "INT")
    df = cast_columns(df, ["review_creation_date", "review_answer_timestamp"], "TIMESTAMP")

    return (df
        .withColumn("is_valid_score",
                    F.coalesce(F.col("review_score").between(1, 5), F.lit(False)))
        .withColumn("has_comment",
                    F.col("review_comment_title").isNotNull() |
                    F.col("review_comment_message").isNotNull()))


def run(spark: SparkSession) -> None:
    df = transform_reviews(read_csv(spark, "olist_order_reviews_dataset.csv"))
    check_key(df, ["review_id", "order_id"], "reviews")
    save_table(df, "reviews")