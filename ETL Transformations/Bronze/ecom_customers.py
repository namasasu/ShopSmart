"""
Bronze Layer: E-commerce Customers (Raw)

Source: Custom Java app (AWS RDS MySQL) - users table
Ingestion: Qlik Replicate CDC (Real-time, <2 min latency)
Volume: 2.8M rows
Target: shopsmart.bronze.ecom_customers_raw
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="shopsmart.bronze.ecom_customers_raw",
    comment="Raw e-commerce customer data from MySQL via Qlik Replicate CDC",
    table_properties={
        "quality": "bronze",
        "source_system": "ECOMMERCE_MYSQL",
        "source_table": "users",
        "pipelines.autoOptimize.zOrderCols": "_bronze_ingestion_date"
    },
    partition_cols=["_bronze_ingestion_date"]
)
def ecom_customers_raw():
    """
    Ingest e-commerce customer data from staging table with 2-year sample data.
    
    TODO: Replace with streaming Auto Loader once source credentials are configured.
    All columns are stored as STRING (schema-on-read) to preserve exact source data.
    """
    # Read from staging table with 2-year sample data
    return (
        spark.read.table("shopsmart.staging.ecom_customers")
        .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
        .withColumn("_bronze_source_system", F.lit("ECOMMERCE_MYSQL"))
        .withColumn("_bronze_source_table", F.lit("users"))
        .withColumn("_bronze_ingestion_date", F.current_date())
        .withColumn("_bronze_file_path", F.lit("/mnt/bronze/ecom_customers/sample_data.json"))
    )
    
    # TODO: Uncomment and configure when source credentials are ready
    # return (
    #     spark.readStream
    #     .format("cloudFiles")
    #     .option("cloudFiles.format", "json")
    #     .option("cloudFiles.inferColumnTypes", "false")
    #     .option("cloudFiles.schemaHints", """
    #         user_id STRING,
    #         email STRING,
    #         first_name STRING,
    #         last_name STRING,
    #         mobile_number STRING,
    #         billing_postal_code STRING,
    #         billing_city STRING,
    #         billing_province STRING,
    #         created_at STRING,
    #         last_login STRING
    #     """)
    #     .load("/Volumes/shopsmart/bronze/ecommerce_cdc/customers/")
    #     .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
    #     .withColumn("_bronze_source_system", F.lit("ECOMMERCE_MYSQL"))
    #     .withColumn("_bronze_source_table", F.lit("users"))
    #     .withColumn("_bronze_ingestion_date", F.to_date(F.current_timestamp()))
    #     .withColumn("_bronze_file_path", F.input_file_name())
    # )
