from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    comment="Silver layer: Cleaned and validated transaction data"
)
@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_product_id", "product_id IS NOT NULL")
@dp.expect_or_drop("valid_quantity", "quantity > 0")
@dp.expect_or_drop("valid_unit_price", "unit_price >= 0")
@dp.expect_or_drop("valid_total_amount", "total_amount >= 0")
@dp.expect_or_drop("valid_transaction_date", "transaction_date IS NOT NULL")
def silver_transactions():
    """
    Clean and validate bronze transaction data.
    Apply data quality rules to ensure:
    - Required fields are not null (transaction_id, customer_id, product_id, transaction_date)
    - Quantity is positive
    - Prices are non-negative
    - Product names are standardized with aggressive cleaning:
        * Remove leading/trailing whitespace
        * Remove leading/trailing special characters
        * Collapse multiple spaces into single space
        * Convert to proper Title Case
        * Remove extra punctuation and special characters
    """
    return (
        spark.readStream.table("bronze_transactions")
        .select(
            "transaction_id",
            "transaction_date",
            "customer_id",
            "product_id",
            # Aggressive product_name standardization:
            # 1. Trim leading/trailing whitespace
            # 2. Replace multiple whitespace chars (spaces, tabs, newlines) with single space
            # 3. Remove leading/trailing special characters (keep only alphanumeric at edges)
            # 4. Convert to Title Case for consistency
            # 5. Final cleanup: remove extra spaces around hyphens and collapse remaining multiple spaces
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
                        "\\s*-\\s*",  # Standardize hyphens (remove spaces around them)
                        "-"
                    ),
                    "\\s+",  # Final: collapse any remaining multiple spaces
                    " "
                )
            ).alias("product_name"),
            "category",
            "quantity",
            "unit_price",
            "total_amount",
            "store_location",
            "payment_method"
        )
    )
