"""Gold layer Star Schema builder: conformed dimensions and single-grain fact tables."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _join_scd2_dim(
    fact_df: DataFrame,
    dim_df: DataFrame,
    natural_key: str,
    sk_col: str,
    event_ts_col: str,
) -> DataFrame:
    """Lookup point-in-time surrogate key with fallback to current row, else -1 Unknown."""
    dim_cols = dim_df.select(
        F.col(natural_key).alias("_dim_nk"),
        F.col(sk_col).alias("_dim_sk"),
        F.col("effective_from").alias("_eff_from"),
        F.col("effective_to").alias("_eff_to"),
        F.col("is_current").alias("_is_curr"),
    )

    pit_match = fact_df.alias("f").join(
        F.broadcast(dim_cols.filter(F.col("_dim_sk") != -1)).alias("d_pit"),
        on=(
            (F.col(f"f.{natural_key}") == F.col("d_pit._dim_nk"))
            & (F.col(f"f.{event_ts_col}") >= F.col("d_pit._eff_from"))
            & (F.col(f"f.{event_ts_col}") < F.col("d_pit._eff_to"))
        ),
        how="left",
    )

    curr_dim = (
        dim_cols.filter((F.col("_dim_sk") != -1) & F.col("_is_curr"))
        .select(F.col("_dim_nk").alias("_curr_nk"), F.col("_dim_sk").alias("_curr_sk"))
    )

    with_fallback = pit_match.join(
        F.broadcast(curr_dim),
        on=(F.col(f"f.{natural_key}") == F.col("_curr_nk")),
        how="left",
    )

    return with_fallback.withColumn(
        sk_col,
        F.coalesce(F.col("d_pit._dim_sk"), F.col("_curr_sk"), F.lit(-1).cast("long")),
    ).drop("_dim_nk", "_dim_sk", "_eff_from", "_eff_to", "_is_curr", "_curr_nk", "_curr_sk")


def build_gold_layer(
    spark: SparkSession,
    silver_root: str | Path,
    gold_root: str | Path,
) -> None:
    """Build Gold Star Schema tables (`dim_customer`, `dim_product`, `dim_date`,
    `fact_orders`, `fact_payments`) from Silver Delta tables.
    """
    s_root = Path(silver_root)
    g_root = Path(gold_root)
    g_root.mkdir(parents=True, exist_ok=True)

    dim_customer = spark.read.format("delta").load(str(s_root / "customers"))
    dim_product = spark.read.format("delta").load(str(s_root / "products"))
    orders_silver = spark.read.format("delta").load(str(s_root / "orders"))
    payments_silver = spark.read.format("delta").load(str(s_root / "payments"))

    # Copy conformed SCD2 dimensions to Gold
    dim_customer.select(
        "customer_sk",
        "customer_id",
        "full_name",
        "email_hash",
        "loyalty_tier",
        "city",
        "state",
        "effective_from",
        "effective_to",
        "is_current",
    ).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        str(g_root / "dim_customer")
    )

    dim_product.select(
        "product_sk",
        "product_id",
        "product_name",
        "category",
        "unit_price",
        "is_active",
        "effective_from",
        "effective_to",
        "is_current",
    ).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        str(g_root / "dim_product")
    )

    # Conformed DimDate across order and payment dates
    order_dates = orders_silver.select(F.to_date("order_ts").alias("calendar_date"))
    payment_dates = payments_silver.select(F.to_date("payment_ts").alias("calendar_date"))
    dim_date = (
        order_dates.union(payment_dates)
        .filter(F.col("calendar_date").isNotNull())
        .distinct()
        .withColumn("date_sk", F.date_format("calendar_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("calendar_date"))
        .withColumn("month", F.month("calendar_date"))
        .withColumn("day", F.dayofmonth("calendar_date"))
        .withColumn("day_of_week", F.date_format("calendar_date", "E"))
        .withColumn("is_weekend", F.dayofweek("calendar_date").isin([1, 7]))
    )
    dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        str(g_root / "dim_date")
    )

    # Active Orders Fact (grain: one row per active non-deleted order)
    active_orders = orders_silver.filter(~F.col("is_deleted"))
    orders_with_cust = _join_scd2_dim(
        active_orders, dim_customer, "customer_id", "customer_sk", "order_ts"
    )
    orders_enriched = _join_scd2_dim(
        orders_with_cust, dim_product, "product_id", "product_sk", "order_ts"
    )

    fact_orders = orders_enriched.select(
        "order_id",
        "customer_sk",
        "product_sk",
        F.date_format(F.to_date("order_ts"), "yyyyMMdd").cast("int").alias("order_date_sk"),
        "quantity",
        F.col("total_amount").cast("decimal(12,2)").alias("order_amount"),
        "order_status",
        "order_ts",
        "updated_at",
    )
    fact_orders.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        str(g_root / "fact_orders")
    )

    # Payments Fact (grain: one row per payment transaction)
    active_payments = payments_silver.filter(~F.col("is_deleted"))
    order_cust_lookup = orders_silver.select("order_id", "customer_id")
    payments_with_cust = active_payments.join(order_cust_lookup, on="order_id", how="left")
    payments_enriched = _join_scd2_dim(
        payments_with_cust, dim_customer, "customer_id", "customer_sk", "payment_ts"
    )

    fact_payments = payments_enriched.select(
        "payment_id",
        "order_id",
        "customer_sk",
        F.date_format(F.to_date("payment_ts"), "yyyyMMdd").cast("int").alias("payment_date_sk"),
        "payment_method",
        "payment_status",
        F.col("amount").cast("decimal(12,2)").alias("payment_amount"),
        "payment_ts",
        "updated_at",
    )
    fact_payments.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        str(g_root / "fact_payments")
    )
