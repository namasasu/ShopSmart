"""
Bronze Layer: SAP Customers (Raw)

Source: SAP ECC 6.0 - KNA1 (General Data) + KNVV (Sales Data) tables
Ingestion: Qlik Replicate CDC (Real-time)
Volume: 3.5M rows
Target: shopsmart.bronze.customers_sap_raw
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="shopsmart.bronze.customers_sap_raw",
    comment="Raw customer master data from SAP ERP via Qlik Replicate CDC",
    table_properties={
        "quality": "bronze",
        "source_system": "SAP_ERP",
        "source_table": "KNA1,KNVV",
        "pipelines.autoOptimize.zOrderCols": "_bronze_ingestion_date"
    },
    partition_cols=["_bronze_ingestion_date"]
)
def customers_sap_raw():
    """
    Ingest SAP customer master data from staging table with 2-year sample data.
    
    TODO: Replace with streaming Auto Loader once source credentials are configured.
    All columns are stored as STRING (schema-on-read) to preserve exact source data.
    """
    return (
        spark.read.table("shopsmart.staging.sap_customers")
        .withColumn("KTOKD", F.lit(None).cast("string"))
        .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
        .withColumn("_bronze_source_system", F.lit("SAP_ERP"))
        .withColumn("_bronze_source_table", F.lit("KNA1,KNVV"))
        .withColumn("_bronze_ingestion_date", F.current_date())
        .withColumn("_bronze_file_path", F.lit("/mnt/bronze/sap_customers/sample_data.json"))
    )
