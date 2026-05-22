from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    comment="Gold layer: Daily transaction metrics and aggregations",
    cluster_by=["transaction_date"]
)
def gold_daily_transactions():
    """
    Aggregate transaction data to track daily metrics including:
    - Total number of transactions
    - Total revenue
    - Average transaction amount
    - Number of unique customers
    - Number of unique products sold
    - Transaction breakdown by payment method
    """
    return (
        spark.read.table("silver_transactions")
        .withColumn("transaction_date_only", F.to_date("transaction_date"))
        .groupBy("transaction_date_only")
        .agg(
            F.count("*").alias("total_transactions"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_transaction_amount"),
            F.sum("quantity").alias("total_items_sold"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.countDistinct("product_id").alias("unique_products"),
            F.countDistinct("store_location").alias("active_stores"),
            F.collect_set("payment_method").alias("payment_methods_used")
        )
        .withColumnRenamed("transaction_date_only", "transaction_date")
        .orderBy("transaction_date")
    )
