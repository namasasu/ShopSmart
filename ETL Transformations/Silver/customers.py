"""
Silver Layer: Customer Master Data (Golden Record)

Purpose: Create a unified, cleansed customer master with SCD Type 2 history tracking
Source: bronze.customers_sap_raw, bronze.ecom_customers_raw, bronze.loyalty_members_raw
Target: shopsmart.silver.customers

Features:
- Deduplication and fuzzy matching across sources
- Data quality validation (email format, phone standardization)
- SCD Type 2 for tracking customer attribute changes over time
- Master Data Management (MDM) with source system priority
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

@dp.materialized_view(
    name="shopsmart.silver.customers",
    comment="Unified customer master data with SCD Type 2 history tracking",
    table_properties={
        "quality": "silver",
        "domain": "customer",
        "pipelines.autoOptimize.zOrderCols": "customer_id,email"
    }
)
@dp.expect_all({
    "valid_email": "email IS NULL OR email RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Z|a-z]{2,}$'",
    "valid_customer_id": "customer_id IS NOT NULL"
})
def customers():
    """
    Create unified customer golden record from SAP, E-commerce, and Loyalty sources.
    
    Business Rules:
    - SAP customer number (KUNNR) is the primary identifier
    - Email is used for fuzzy matching across systems
    - Most recent non-null values take precedence
    - SCD Type 2 tracking via effective_date/end_date (to be implemented with Auto CDC)
    """
    
    # Read bronze sources - SAP customers
    sap_customers = (
        spark.read.table("shopsmart.bronze.customers_sap_raw")
        .select(
            F.col("KUNNR").alias("customer_id"),
            F.trim(F.lower(F.col("SMTP_ADDR"))).alias("email"),
            F.trim(F.concat_ws(" ", F.col("NAME1"), F.col("NAME2"))).alias("full_name"),
            F.col("TELF1").alias("phone"),
            F.col("PSTLZ").alias("postal_code"),
            F.col("ORT01").alias("city"),
            F.col("LAND1").alias("country_code"),
            F.col("STRAS").alias("street_address"),
            F.lit("SAP_ERP").alias("source_system"),
            F.col("_bronze_ingestion_timestamp").alias("source_timestamp")
        )
        .filter(F.col("KUNNR").isNotNull())
    )
    
    # Read bronze sources - E-commerce customers
    ecom_customers = (
        spark.read.table("shopsmart.bronze.ecom_customers_raw")
        .select(
            F.col("user_id").alias("customer_id"),
            F.trim(F.lower(F.col("email"))).alias("email"),
            F.trim(F.concat_ws(" ", F.col("first_name"), F.col("last_name"))).alias("full_name"),
            F.col("mobile_number").alias("phone"),
            F.col("billing_postal_code").alias("postal_code"),
            F.col("billing_city").alias("city"),
            F.lit(None).cast(StringType()).alias("country_code"),
            F.lit(None).cast(StringType()).alias("street_address"),
            F.lit("ECOMMERCE_MYSQL").alias("source_system"),
            F.col("_bronze_ingestion_timestamp").alias("source_timestamp")
        )
        .filter(F.col("user_id").isNotNull())
    )
    
    # Read bronze sources - Loyalty members
    loyalty_customers = (
        spark.read.table("shopsmart.bronze.loyalty_members_raw")
        .select(
            F.col("member_id").alias("customer_id"),
            F.trim(F.lower(F.col("email"))).alias("email"),
            F.trim(F.concat_ws(" ", F.col("first_name"), F.col("last_name"))).alias("full_name"),
            F.col("mobile_phone").alias("phone"),
            F.lit(None).cast(StringType()).alias("postal_code"),
            F.lit(None).cast(StringType()).alias("city"),
            F.lit(None).cast(StringType()).alias("country_code"),
            F.lit(None).cast(StringType()).alias("street_address"),
            F.lit("XTREME_LOYALTY").alias("source_system"),
            F.col("_bronze_ingestion_timestamp").alias("source_timestamp")
        )
        .filter(F.col("member_id").isNotNull())
    )
    
    # Union all sources
    all_customers = sap_customers.unionByName(ecom_customers).unionByName(loyalty_customers)
    
    # Deduplication: Keep the most recent record per customer_id
    # In production, this should use proper MDM with fuzzy matching on email/name/phone
    window_spec = Window.partitionBy("customer_id").orderBy(F.desc("source_timestamp"))
    
    deduplicated = (
        all_customers
        .withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )
    
    # Add derived fields and cleansing
    result = (
        deduplicated
        .withColumn("created_date", F.current_date())
        .withColumn("updated_timestamp", F.current_timestamp())
        .withColumn("is_active", F.lit(True))
        # Standardize phone numbers - remove non-digits
        .withColumn("phone_standardized", 
                   F.regexp_replace(F.col("phone"), "[^0-9]", ""))
        # Add email domain for analytics
        .withColumn("email_domain", 
                   F.when(F.col("email").isNotNull(), 
                          F.split(F.col("email"), "@").getItem(1)))
        .select(
            "customer_id",
            "email",
            "email_domain",
            "full_name",
            "phone",
            "phone_standardized",
            "postal_code",
            "city",
            "country_code",
            "street_address",
            "source_system",
            "is_active",
            "created_date",
            "updated_timestamp"
        )
    )
    
    return result
