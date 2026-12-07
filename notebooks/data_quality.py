from pyspark.sql import functions as F


def audit_duplicate_keys(orders, prior, train, products, aisles, departments):
    """Compare raw row counts and the uniqueness of the keys used by the pipeline."""
    tables = [
        ("orders", orders, ["order_id"]),
        ("order_products__prior", prior, ["order_id", "product_id"]),
        ("order_products__train", train, ["order_id", "product_id"]),
        ("products", products, ["product_id"]),
        ("aisles", aisles, ["aisle_id"]),
        ("departments", departments, ["department_id"]),
    ]
    results = []
    for name, frame, keys in tables:
        counts = frame.groupBy(*keys).agg(F.count("*").alias("rows_per_key"))
        totals = counts.agg(
            F.coalesce(F.sum("rows_per_key"), F.lit(0)).alias("input_rows"),
            F.count(F.when(F.col("rows_per_key") > 1, 1)).alias("duplicate_keys"),
            F.coalesce(F.sum(F.col("rows_per_key") - 1), F.lit(0)).alias("extra_duplicate_rows"),
        ).first()
        results.append({
            "check": "duplicate_keys",
            "scope": name,
            "key_columns": ", ".join(keys),
            "input_rows": totals.input_rows,
            "duplicate_keys": totals.duplicate_keys,
            "extra_duplicate_rows": totals.extra_duplicate_rows,
            "status": "OK" if totals.duplicate_keys == 0 else "REVIEW",
        })
    return results
