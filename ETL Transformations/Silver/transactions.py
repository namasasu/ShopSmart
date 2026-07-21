"""
Silver Layer: Unified Transactions

Purpose: Combine and standardize all transaction sources (POS + E-commerce)
Source: bronze.pos_transactions_raw, bronze.ecom_orders_raw
Target: shopsmart.silver.transactions

Features:
- Unified transaction schema across channels (POS, E-commerce)
- Data type casting and validation
- Currency standardization
- Business rule enforcement
- Referential integrity with customers and products
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *

@dp.materialized_view(
    name="shopsmart.silver.transactions",
    comment="Unified transactions from all sales channels (POS + E-commerce)",
    table_properties={
        "quality": "silver",
        "domain": "transaction",
        "pipelines.autoOptimize.zOrderCols": "transaction_date,channel"
    },
    partition_cols=["transaction_date"]
)
@dp.expect_all({
    "valid_transaction_id": "transaction_id IS NOT NULL",
    "valid_transaction_date": "transaction_date IS NOT NULL",
    "positive_amount": "transaction_amount > 0",
    "valid_currency": "currency IN ('ZAR', 'USD', 'EUR', 'GBP')",
    "valid_channel": "channel IN ('POS', 'ECOMMERCE')"
})
def transactions():
    """
    Create unified transaction fact table from POS and E-commerce sources.
    
    Business Rules:
    - Standardize transaction IDs with channel prefix
    - Cast all amounts to decimal with 2 decimal places
    - Standardize date formats
    - Default currency to ZAR if missing
    - Filter out cancelled/voided transactions
    """
    
    # POS Transactions from SAP
    pos_transactions = (
        spark.read.table("shopsmart.bronze.pos_transactions_raw")
        .withColumn("transaction_id", F.concat(F.lit("POS-"), F.col("ZPOS_TRANS_ID")))
        .withColumn("customer_id", F.regexp_replace(F.col("KUNNR"), "^0+", ""))
        .withColumn("product_id", F.regexp_replace(F.col("MATNR"), "^0+", ""))
        .withColumn("store_id", F.col("WERKS"))
        .withColumn("channel", F.lit("POS"))
        
        # Date parsing - SAP date format is typically YYYYMMDD
        .withColumn("transaction_date", 
                   F.to_date(F.col("BUDAT"), "yyyyMMdd"))
        .withColumn("transaction_timestamp",
                   F.to_timestamp(F.col("BUDAT"), "yyyyMMdd"))
        
        # Amount and currency
        .withColumn("transaction_amount", 
                   F.col("NETWR").cast(DecimalType(18, 2)))
        .withColumn("currency", 
                   F.coalesce(F.trim(F.col("WAERS")), F.lit("ZAR")))
        
        # Quantity
        .withColumn("quantity", 
                   F.col("MENGE").cast(DecimalType(18, 3)))
        
        # Payment method (not available in POS, set to unknown)
        .withColumn("payment_method", F.lit("UNKNOWN"))
        
        # Filter valid transactions
        .filter(F.col("ZPOS_TRANS_ID").isNotNull())
        .filter(F.col("BUDAT").isNotNull())
        .filter(F.col("NETWR").isNotNull())
        .filter(F.col("NETWR").cast(DecimalType(18, 2)) > 0)
        
        .select(
            "transaction_id",
            "customer_id",
            "product_id",
            "store_id",
            "channel",
            "transaction_date",
            "transaction_timestamp",
            "transaction_amount",
            "currency",
            "quantity",
            "payment_method"
        )
    )
    
    # E-commerce Transactions
    ecom_transactions = (
        spark.read.table("shopsmart.bronze.ecom_orders_raw")
        .withColumn("transaction_id", F.concat(F.lit("ECOM-"), F.col("order_id")))
        .withColumn("customer_id", F.col("user_id"))
        .withColumn("product_id", F.lit(None).cast(StringType()))  # Product ID not in order header
        .withColumn("store_id", F.lit("ONLINE"))
        .withColumn("channel", F.lit("ECOMMERCE"))
        
        # Date parsing - assuming ISO format
        .withColumn("transaction_date", 
                   F.to_date(F.col("order_date")))
        .withColumn("transaction_timestamp",
                   F.to_timestamp(F.col("order_date")))
        
        # Amount and currency
        .withColumn("transaction_amount", 
                   F.col("grand_total").cast(DecimalType(18, 2)))
        .withColumn("currency", 
                   F.coalesce(F.trim(F.col("currency")), F.lit("ZAR")))
        
        # Quantity (not available at order header level)
        .withColumn("quantity", F.lit(1).cast(DecimalType(18, 3)))
        
        # Payment method
        .withColumn("payment_method", 
                   F.upper(F.trim(F.col("payment_method"))))
        
        # Filter valid transactions - exclude cancelled orders
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("order_date").isNotNull())
        .filter(F.col("grand_total").isNotNull())
        .filter(F.col("grand_total").cast(DecimalType(18, 2)) > 0)
        .filter(F.coalesce(F.col("order_status"), F.lit("PENDING")) != "CANCELLED")
        
        .select(
            "transaction_id",
            "customer_id",
            "product_id",
            "store_id",
            "channel",
            "transaction_date",
            "transaction_timestamp",
            "transaction_amount",
            "currency",
            "quantity",
            "payment_method"
        )
    )
    
    # Union all transaction sources
    all_transactions = pos_transactions.unionByName(ecom_transactions)
    
    # Add derived fields
    result = (
        all_transactions
        .withColumn("transaction_year", F.year("transaction_date"))
        .withColumn("transaction_month", F.month("transaction_date"))
        .withColumn("transaction_quarter", F.quarter("transaction_date"))
        .withColumn("day_of_week", F.dayofweek("transaction_date"))
        .withColumn("is_weekend", 
                   F.when(F.col("day_of_week").isin(1, 7), True).otherwise(False))
        .withColumn("created_timestamp", F.current_timestamp())
        
        .select(
            "transaction_id",
            "customer_id",
            "product_id",
            "store_id",
            "channel",
            "transaction_date",
            "transaction_timestamp",
            "transaction_amount",
            "currency",
            "quantity",
            "payment_method",
            "transaction_year",
            "transaction_month",
            "transaction_quarter",
            "day_of_week",
            "is_weekend",
            "created_timestamp"
        )
    )
    
    return result
