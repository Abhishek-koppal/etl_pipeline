from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.materialized_view(
    comment="Product reference: Canonical product_id to product_name mapping"
)
def product_reference():
    """
    Create a canonical mapping of product_id to standardized product_name.
    For each product_id, select the most frequent product_name after standardization.
    This ensures consistency across all transactions for the same product.
    """
    # Read from bronze and apply the same standardization as silver
    df = spark.read.table("bronze_transactions")
    
    # Standardize product names
    standardized = df.select(
        "product_id",
        F.trim(
            F.regexp_replace(
                F.regexp_replace(
                    F.initcap(
                        F.regexp_replace(
                            F.regexp_replace(
                                F.trim(F.col("product_name")),
                                "[\\s\\t\\n\\r]+",  # Replace all whitespace with single space
                                " "
                            ),
                            "^[^a-zA-Z0-9]+|[^a-zA-Z0-9]+$",  # Remove leading/trailing non-alphanumeric
                            ""
                        )
                    ),
                    "\\s*-\\s*",  # Standardize hyphens
                    "-"
                ),
                "\\s+",  # Collapse multiple spaces
                " "
            )
        ).alias("product_name_clean")
    ).where("product_id IS NOT NULL AND product_name IS NOT NULL")
    
    # Count occurrences of each product_id + product_name combination
    product_counts = (
        standardized
        .groupBy("product_id", "product_name_clean")
        .agg(F.count("*").alias("occurrence_count"))
    )
    
    # For each product_id, select the product_name with the highest occurrence count
    window_spec = Window.partitionBy("product_id").orderBy(
        F.desc("occurrence_count"),
        F.asc("product_name_clean")  # Tie-breaker: alphabetically first
    )
    
    return (
        product_counts
        .withColumn("rank", F.row_number().over(window_spec))
        .where("rank = 1")
        .select(
            F.col("product_id"),
            F.col("product_name_clean").alias("product_name_canonical")
        )
    )
