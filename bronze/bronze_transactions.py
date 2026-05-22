from pyspark import pipelines as dp

@dp.table(
    comment="Bronze layer: Raw transactions data ingested from source table"
)
def bronze_transactions():
    """
    Ingest raw transaction data from the source table.
    This is the bronze layer with no transformations applied.
    """
    return spark.readStream.table("firstpipeline.endtoend.transactions")
