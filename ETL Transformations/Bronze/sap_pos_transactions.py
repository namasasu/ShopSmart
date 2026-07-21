"""
Bronze Layer: SAP POS Transactions (Raw)

Source: SAP ECC 6.0 - ZPOS_TRANS table
Ingestion: Qlik Replicate CDC (Real-time, <5 min latency)
Volume: 2.5M rows/day
Target: shopsmart.bronze.pos_transactions_raw
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="shopsmart.bronze.pos_transactions_raw",
    comment="Raw POS transactions from SAP ERP via Qlik Replicate CDC",
    table_properties={
        "quality": "bronze",
        "source_system": "SAP_ERP",
        "source_table": "ZPOS_TRANS",
        "pipelines.autoOptimize.zOrderCols": "_bronze_ingestion_date"
    },
    partition_cols=["_bronze_ingestion_date"]
)
def pos_transactions_raw():
    """
    Ingest POS transactions from staging table with 2-year sample data.
    
    TODO: Replace with streaming Auto Loader once source credentials are configured.
    All columns are stored as STRING (schema-on-read) to preserve exact source data.
    """
    return (
        spark.read.table("shopsmart.staging.pos_transactions")
        .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
        .withColumn("_bronze_source_system", F.lit("SAP_ERP"))
        .withColumn("_bronze_source_table", F.lit("ZPOS_TRANS"))
        .withColumn("_bronze_ingestion_date", F.current_date())
        .withColumn("_bronze_file_path", F.lit("/mnt/bronze/pos_transactions/sample_data.json"))
    )
