"""
Bronze Layer: Loyalty Program Members (Raw)

Source: Xtreme Loyalty (SaaS platform, REST API) - /api/v2/members
Ingestion: Fivetran (Daily 4:00 AM SAST)
Volume: 3.5M rows
Target: shopsmart.bronze.loyalty_members_raw
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="shopsmart.bronze.loyalty_members_raw",
    comment="Raw loyalty member data from Xtreme Loyalty SaaS via Fivetran",
    table_properties={
        "quality": "bronze",
        "source_system": "XTREME_LOYALTY",
        "source_table": "/api/v2/members",
        "pipelines.autoOptimize.zOrderCols": "_bronze_ingestion_date"
    },
    partition_cols=["_bronze_ingestion_date"]
)
def loyalty_members_raw():
    """
    Ingest loyalty member data from staging table with 2-year sample data.
    
    TODO: Replace with streaming Auto Loader once source credentials are configured.
    All columns are stored as STRING (schema-on-read) to preserve exact source data.
    """
    # Read from staging table with 2-year sample data
    return (
        spark.read.table("shopsmart.staging.loyalty_members")
        .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
        .withColumn("_bronze_source_system", F.lit("XTREME_LOYALTY"))
        .withColumn("_bronze_source_table", F.lit("/api/v2/members"))
        .withColumn("_bronze_ingestion_date", F.current_date())
        .withColumn("_bronze_file_path", F.lit("/mnt/bronze/loyalty_members/sample_data.json"))
    )
    
    # TODO: Uncomment and configure when source credentials are ready
    # return (
    #     spark.readStream
    #     .format("cloudFiles")
    #     .option("cloudFiles.format", "json")
    #     .option("cloudFiles.inferColumnTypes", "false")
    #     .option("cloudFiles.schemaHints", """
    #         member_id STRING,
    #         first_name STRING,
    #         last_name STRING,
    #         email STRING,
    #         mobile_phone STRING,
    #         date_joined STRING,
    #         loyalty_tier STRING,
    #         points_balance STRING,
    #         _fivetran_synced STRING,
    #         _fivetran_deleted STRING
    #     """)
    #     .load("/Volumes/shopsmart/bronze/loyalty_api/members/")
    #     .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
    #     .withColumn("_bronze_source_system", F.lit("XTREME_LOYALTY"))
    #     .withColumn("_bronze_source_table", F.lit("/api/v2/members"))
    #     .withColumn("_bronze_ingestion_date", F.to_date(F.current_timestamp()))
    #     .withColumn("_bronze_file_path", F.input_file_name())
    # )
