"""
Bronze Layer: SAP Materials Master (Raw)

Source: SAP ECC 6.0 - MARA (General Material Data) + MARC (Plant Data) tables
Ingestion: Daily snapshot (Daily 2:00 AM SAST)
Volume: 15K rows
Target: shopsmart.bronze.materials_master_raw
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="shopsmart.bronze.materials_master_raw",
    comment="Raw product/materials master data from SAP ERP daily snapshot",
    table_properties={
        "quality": "bronze",
        "source_system": "SAP_ERP",
        "source_table": "MARA,MARC",
        "pipelines.autoOptimize.zOrderCols": "_bronze_ingestion_date"
    },
    partition_cols=["_bronze_ingestion_date"]
)
def materials_master_raw():
    """
    Ingest SAP materials master data from staging table with 2-year sample data.
    
    TODO: Replace with streaming Auto Loader once source credentials are configured.
    All columns are stored as STRING (schema-on-read) to preserve exact source data.
    """
    # Read from staging table with 2-year sample data
    return (
        spark.read.table("shopsmart.staging.materials_master")
        .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
        .withColumn("_bronze_source_system", F.lit("SAP_ERP"))
        .withColumn("_bronze_source_table", F.lit("MARA,MARC"))
        .withColumn("_bronze_ingestion_date", F.current_date())
        .withColumn("_bronze_file_path", F.lit("/mnt/bronze/materials_master/sample_data.json"))
    )
    
    # TODO: Uncomment and configure when source credentials are ready
    # return (
    #     spark.readStream
    #     .format("cloudFiles")
    #     .option("cloudFiles.format", "json")
    #     .option("cloudFiles.inferColumnTypes", "false")
    #     .option("cloudFiles.schemaHints", """
    #         MATNR STRING,
    #         MAKTX STRING,
    #         MTART STRING,
    #         MATKL STRING,
    #         MEINS STRING,
    #         WERKS STRING,
    #         PRCTR STRING,
    #         LABST STRING,
    #         VKORG STRING
    #     """)
    #     .load("/Volumes/shopsmart/bronze/sap_batch/materials_master/")
    #     .withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
    #     .withColumn("_bronze_source_system", F.lit("SAP_ERP"))
    #     .withColumn("_bronze_source_table", F.lit("MARA,MARC"))
    #     .withColumn("_bronze_ingestion_date", F.to_date(F.current_timestamp()))
    #     .withColumn("_bronze_file_path", F.input_file_name())
    # )
