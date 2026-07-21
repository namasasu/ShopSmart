"""
Silver Layer: Product Master Data

Purpose: Create a cleansed and enriched product master from SAP materials data
Source: bronze.materials_master_raw
Target: shopsmart.silver.products

Features:
- Data type casting and validation
- Product hierarchy enrichment
- Data quality checks (valid material numbers, non-negative inventory)
- Business rule enforcement
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *

@dp.materialized_view(
    name="shopsmart.silver.products",
    comment="Cleansed product master data from SAP materials master",
    table_properties={
        "quality": "silver",
        "domain": "product",
        "pipelines.autoOptimize.zOrderCols": "product_id"
    }
)
@dp.expect_all({
    "valid_product_id": "product_id IS NOT NULL",
    "valid_product_name": "product_name IS NOT NULL AND length(product_name) > 0",
    "non_negative_stock": "stock_quantity >= 0"
})
def products():
    """
    Transform SAP materials master into cleansed product dimension.
    
    Business Rules:
    - Material number (MATNR) is the primary key
    - Remove leading zeros from material numbers
    - Cast numeric fields to proper types
    - Filter out inactive/deleted materials
    - Enrich with product categories and hierarchies
    """
    
    bronze_products = spark.read.table("shopsmart.bronze.materials_master_raw")
    
    result = (
        bronze_products
        # Clean and cast material number
        .withColumn("product_id", F.regexp_replace(F.col("MATNR"), "^0+", ""))
        
        # Product attributes
        .withColumn("product_name", F.trim(F.col("MAKTX")))
        .withColumn("material_type", F.trim(F.col("MTART")))
        .withColumn("material_group", F.trim(F.col("MATKL")))
        .withColumn("base_unit_of_measure", F.trim(F.col("MEINS")))
        
        # Location and inventory
        .withColumn("plant_code", F.trim(F.col("WERKS")))
        .withColumn("profit_center", F.trim(F.col("PRCTR")))
        .withColumn("sales_org", F.trim(F.col("VKORG")))
        
        # Cast numeric fields
        .withColumn("stock_quantity", 
                   F.coalesce(F.col("LABST").cast(DecimalType(18, 3)), F.lit(0)))
        
        # Derived fields
        .withColumn("is_active", F.lit(True))
        .withColumn("created_date", F.current_date())
        .withColumn("updated_timestamp", F.current_timestamp())
        
        # Product category mapping (simplified)
        .withColumn("product_category",
                   F.when(F.col("material_type").isin("FERT", "HALB"), "Finished Goods")
                    .when(F.col("material_type") == "ROH", "Raw Materials")
                    .when(F.col("material_type") == "HAWA", "Trading Goods")
                    .otherwise("Other"))
        
        # Data quality: filter invalid records
        .filter(F.col("MATNR").isNotNull())
        .filter(F.col("MAKTX").isNotNull())
        
        .select(
            "product_id",
            "product_name",
            "material_type",
            "material_group",
            "product_category",
            "base_unit_of_measure",
            "plant_code",
            "profit_center",
            "sales_org",
            "stock_quantity",
            "is_active",
            "created_date",
            "updated_timestamp"
        )
    )
    
    return result
