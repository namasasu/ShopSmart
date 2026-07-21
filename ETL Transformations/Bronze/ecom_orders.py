"""
Bronze Layer: E-commerce Orders (Raw)

Source: Custom Java app (AWS RDS MySQL) - orders + order_items tables
Ingestion: Qlik Replicate CDC (Real-time, <2 min latency)
Volume: 450K rows/day
Target: shopsmart.bronze.ecom_orders_raw
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="shopsmart.bronze.ecom_orders_raw",
    comment="Raw e-commerce orders from MySQL via Qlik Replicate CDC",
    table_properties={
        "quality": "bronze",
        "source_system": "ECOMMERCE_MYSQL",
        "source_table": "orders",
        "pipelines.autoOptimize.zOrderCols": "_bronze_ingestion_date"
    },
    partition_cols=["_bronze_ingestion_date"]
)
def ecom_orders_raw():
    """
    Ingest e-commerce orders from staging table with 2-year sample data.
    
    TODO: Replace with streaming Auto Loader once source credentials are configured.
    All columns are stored as STRING (schema-on-read) to preserve exact source data.
    """
    # Read from staging table with 2-year sample data
    return (
        spark.read.table("shopsmart.staging.ecom_orders")
        .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
        .withColumn("_bronze_source_system", F.lit("ECOMMERCE_MYSQL"))
        .withColumn("_bronze_source_table", F.lit("orders"))
        .withColumn("_bronze_ingestion_date", F.current_date())
        .withColumn("_bronze_file_path", F.lit("/mnt/bronze/ecom_orders/sample_data.json"))
    )
    
    # TODO: Uncomment and configure when source credentials are ready
    # return (
    #     spark.readStream
    #     .format("cloudFiles")
    #     .option("cloudFiles.format", "json")
    #     .option("cloudFiles.inferColumnTypes", "false")
    #     .option("cloudFiles.schemaHints", """
    #         order_id STRING,
    #         user_id STRING,
    #         order_date STRING,
    #         grand_total STRING,
    #         currency STRING,
    #         order_status STRING,
    #         payment_method STRING,
    #         shipping_address STRING
    #     """)
    #     .load("/Volumes/shopsmart/bronze/ecommerce_cdc/orders/")
    #     .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
    #     .withColumn("_bronze_source_system", F.lit("ECOMMERCE_MYSQL"))
    #     .withColumn("_bronze_source_table", F.lit("orders"))
    #     .withColumn("_bronze_ingestion_date", F.to_date(F.current_timestamp()))
    #     .withColumn("_bronze_file_path", F.input_file_name())
    # )
