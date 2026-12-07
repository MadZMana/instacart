from pyspark.sql import functions as F


ANCHOR_ORDER = 3
RETURN_DAYS = 30
MODEL_PATH = "hdfs://namenode:9000/instacart/models/gbt_kembali_v1"
FEATURE_COLUMNS = [
    "avg_gap_days", "max_gap_days", "anchor_gap_days", "n_capped_gaps",
    "avg_order_hour", "anchor_order_hour", "share_dow_0_1", "avg_basket_size",
    "max_basket_size", "anchor_basket_size", "reorder_ratio_history",
]
ORDER_SCHEMA = (
    "order_id INT, user_id INT, eval_set STRING, order_number INT, "
    "order_dow INT, order_hour_of_day INT, days_since_prior_order DOUBLE"
)
REPLAY_COLUMNS = [
    "order_id", "user_id", "order_number", "order_dow", "order_hour_of_day",
    "days_since_prior_order", "basket_size", "reordered_items",
]


def enrich_first_orders(spark, hdfs, orders):
    baskets = (
        spark.read.parquet(f"{hdfs}/curated/order_items/eval_set=prior")
        .filter(F.col("order_number").between(1, ANCHOR_ORDER))
        .groupBy("order_id", "user_id", "order_number")
        .agg(F.count("*").alias("basket_size"), F.sum("reordered").alias("reordered_items"))
    )
    return (
        orders.filter(F.col("order_number").between(1, ANCHOR_ORDER))
        .join(baskets, ["order_id", "user_id", "order_number"])
        .select(*REPLAY_COLUMNS)
    )


def features_from_orders(history, keys=("user_id",)):
    """Apply the same feature definitions to training data and replay events."""
    order_number = F.col("order_number")
    gap = F.col("days_since_prior_order")
    at_anchor = order_number == ANCHOR_ORDER
    after_first = order_number > 1
    first_orders = history.filter(order_number.between(1, ANCHOR_ORDER))
    return (
        first_orders.groupBy(*keys)
        .agg(
            F.countDistinct("order_number").alias("orders_seen"),
            F.count("*").alias("history_rows"),
            F.avg(gap).alias("avg_gap_days"),
            F.max(gap).alias("max_gap_days"),
            F.max(F.when(at_anchor, gap)).alias("anchor_gap_days"),
            F.sum((gap >= RETURN_DAYS).cast("int")).alias("n_capped_gaps"),
            F.avg("order_hour_of_day").alias("avg_order_hour"),
            F.max(F.when(at_anchor, F.col("order_hour_of_day"))).alias("anchor_order_hour"),
            F.avg(F.col("order_dow").isin(0, 1).cast("double")).alias("share_dow_0_1"),
            F.avg("basket_size").alias("avg_basket_size"),
            F.max("basket_size").alias("max_basket_size"),
            F.max(F.when(at_anchor, F.col("basket_size"))).alias("anchor_basket_size"),
            (
                F.sum(F.when(after_first, F.col("reordered_items")))
                / F.sum(F.when(after_first, F.col("basket_size")))
            ).alias("reorder_ratio_history"),
        )
        .filter((F.col("orders_seen") == ANCHOR_ORDER) & (F.col("history_rows") == ANCHOR_ORDER))
        .select(*keys, *FEATURE_COLUMNS)
    )
