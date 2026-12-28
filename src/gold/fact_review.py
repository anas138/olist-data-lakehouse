from pyspark.sql import SparkSession

from utils import (read_silver, order_keys, date_key, time_between,
                   check_key, save_gold)


def run(spark: SparkSession) -> None:
    df = (read_silver(spark, "reviews")
        .join(order_keys(spark), "order_id", "left")
        .select(
            "review_id", "order_id",
            "customer_key", "geography_key", "order_date_key",
            date_key("review_creation_date").alias("review_date_key"),
            "review_score", "is_valid_score", "has_comment",
            time_between("review_creation_date", "review_answer_timestamp", 3600)
                .alias("response_hours")))

    check_key(df, ["review_id", "order_id"], "fact_reviews")
    save_gold(df, "fact_reviews")