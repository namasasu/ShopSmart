"""
Gold Layer: Customer 360 View

Purpose: Comprehensive customer analytics combining profile, transactions, and behavior
Source: silver.customers, silver.transactions
Target: shopsmart.gold.customer_360

Features:
- Customer lifetime value (LTV)
- RFM segmentation (Recency, Frequency, Monetary)
- Channel preference analysis
- Customer behavior metrics
- Churn risk indicators
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

@dp.materialized_view(
    name="shopsmart.gold.customer_360",
    comment="Comprehensive customer analytics with RFM segmentation and lifetime value",
    table_properties={
        "quality": "gold",
        "domain": "customer_analytics",
        "pipelines.autoOptimize.zOrderCols": "customer_id,ltv_segment"
    }
)
@dp.expect_all({
    "valid_customer_id": "customer_id IS NOT NULL",
    "non_negative_metrics": "total_transactions >= 0 AND total_revenue >= 0"
})
def customer_360():
    """
    Create comprehensive customer 360 view with behavioral analytics.
    
    Metrics:
    - Transaction counts and revenue by channel
    - Recency, Frequency, Monetary (RFM) scores
    - Customer Lifetime Value (LTV)
    - Average order value and basket size
    - Customer tenure and loyalty indicators
    """
    
    # Load silver tables
    customers = spark.read.table("shopsmart.silver.customers")
    transactions = spark.read.table("shopsmart.silver.transactions")
    
    # Calculate current date for recency calculations
    current_date = F.current_date()
    
    # Aggregate transaction metrics per customer
    customer_transactions = (
        transactions
        .groupBy("customer_id")
        .agg(
            # Overall metrics
            F.count("transaction_id").alias("total_transactions"),
            F.sum("transaction_amount").alias("total_revenue"),
            F.avg("transaction_amount").alias("avg_order_value"),
            F.max("transaction_date").alias("last_transaction_date"),
            F.min("transaction_date").alias("first_transaction_date"),
            
            # Channel breakdown
            F.sum(F.when(F.col("channel") == "POS", F.col("transaction_amount")).otherwise(0)).alias("pos_revenue"),
            F.sum(F.when(F.col("channel") == "ECOMMERCE", F.col("transaction_amount")).otherwise(0)).alias("ecommerce_revenue"),
            F.count(F.when(F.col("channel") == "POS", 1)).alias("pos_transactions"),
            F.count(F.when(F.col("channel") == "ECOMMERCE", 1)).alias("ecommerce_transactions"),
            
            # Temporal patterns
            F.sum(F.when(F.col("is_weekend"), F.col("transaction_amount")).otherwise(0)).alias("weekend_revenue"),
            F.count(F.when(F.col("is_weekend"), 1)).alias("weekend_transactions"),
            
            # Payment method preferences
            F.collect_set("payment_method").alias("payment_methods_used"),
            
            # Quantity metrics
            F.sum("quantity").alias("total_items_purchased")
        )
    )
    
    # Join customer profile with transaction metrics
    customer_360_base = (
        customers
        .join(customer_transactions, "customer_id", "left")
        # Handle customers with no transactions
        .fillna({
            "total_transactions": 0,
            "total_revenue": 0.0,
            "avg_order_value": 0.0,
            "pos_revenue": 0.0,
            "ecommerce_revenue": 0.0,
            "pos_transactions": 0,
            "ecommerce_transactions": 0,
            "weekend_revenue": 0.0,
            "weekend_transactions": 0,
            "total_items_purchased": 0.0
        })
    )
    
    # Calculate RFM metrics and derived features
    result = (
        customer_360_base
        # Recency (days since last transaction)
        .withColumn("recency_days",
                   F.when(F.col("last_transaction_date").isNotNull(),
                          F.datediff(current_date, F.col("last_transaction_date")))
                    .otherwise(9999))
        
        # Customer tenure (days since first transaction)
        .withColumn("customer_tenure_days",
                   F.when(F.col("first_transaction_date").isNotNull(),
                          F.datediff(current_date, F.col("first_transaction_date")))
                    .otherwise(0))
        
        # Average basket size
        .withColumn("avg_basket_size",
                   F.when(F.col("total_transactions") > 0,
                          F.col("total_items_purchased") / F.col("total_transactions"))
                    .otherwise(0))
        
        # Channel preference
        .withColumn("preferred_channel",
                   F.when(F.col("pos_transactions") > F.col("ecommerce_transactions"), "POS")
                    .when(F.col("ecommerce_transactions") > F.col("pos_transactions"), "ECOMMERCE")
                    .otherwise("BALANCED"))
        
        # Weekend shopper indicator
        .withColumn("is_weekend_shopper",
                   F.when((F.col("weekend_transactions") / F.greatest(F.col("total_transactions"), F.lit(1))) > 0.5, True)
                    .otherwise(False))
        
        # Calculate RFM scores using ntile within the dataset
        .withColumn("recency_score", 
                   F.when(F.col("total_transactions") > 0,
                          F.ntile(5).over(Window.orderBy(F.col("recency_days"))))
                    .otherwise(0))
        .withColumn("frequency_score",
                   F.when(F.col("total_transactions") > 0,
                          F.ntile(5).over(Window.orderBy(F.desc("total_transactions"))))
                    .otherwise(0))
        .withColumn("monetary_score",
                   F.when(F.col("total_transactions") > 0,
                          F.ntile(5).over(Window.orderBy(F.desc("total_revenue"))))
                    .otherwise(0))
        
        # Combined RFM score
        .withColumn("rfm_score", 
                   F.concat(
                       F.col("recency_score").cast("string"),
                       F.col("frequency_score").cast("string"),
                       F.col("monetary_score").cast("string")
                   ))
        
        # Customer segmentation based on RFM
        .withColumn("customer_segment",
                   F.when((F.col("recency_score") >= 4) & (F.col("frequency_score") >= 4) & (F.col("monetary_score") >= 4), "Champions")
                    .when((F.col("recency_score") >= 3) & (F.col("frequency_score") >= 3), "Loyal Customers")
                    .when((F.col("recency_score") >= 4) & (F.col("frequency_score") <= 2), "New Customers")
                    .when((F.col("recency_score") <= 2) & (F.col("frequency_score") >= 3), "At Risk")
                    .when((F.col("recency_score") <= 2) & (F.col("frequency_score") <= 2), "Lost")
                    .otherwise("Potential Loyalists"))
        
        # LTV segment (simplified)
        .withColumn("ltv_segment",
                   F.when(F.col("total_revenue") >= 10000, "High Value")
                    .when(F.col("total_revenue") >= 5000, "Medium Value")
                    .when(F.col("total_revenue") > 0, "Low Value")
                    .otherwise("No Purchases"))
        
        # Churn risk indicator (simple rule-based)
        .withColumn("churn_risk",
                   F.when((F.col("recency_days") > 180) & (F.col("customer_tenure_days") > 180), "High")
                    .when((F.col("recency_days") > 90) & (F.col("customer_tenure_days") > 90), "Medium")
                    .when(F.col("recency_days") > 30, "Low")
                    .otherwise("Active"))
        
        # Snapshot timestamp
        .withColumn("snapshot_date", current_date)
        .withColumn("updated_timestamp", F.current_timestamp())
        
        .select(
            # Customer identifiers
            "customer_id",
            "email",
            "full_name",
            "phone",
            "city",
            "country_code",
            "source_system",
            
            # Transaction metrics
            "total_transactions",
            "total_revenue",
            "avg_order_value",
            "avg_basket_size",
            "total_items_purchased",
            "first_transaction_date",
            "last_transaction_date",
            "recency_days",
            "customer_tenure_days",
            
            # Channel metrics
            "pos_transactions",
            "pos_revenue",
            "ecommerce_transactions",
            "ecommerce_revenue",
            "preferred_channel",
            
            # Behavior patterns
            "weekend_transactions",
            "weekend_revenue",
            "is_weekend_shopper",
            "payment_methods_used",
            
            # RFM and segmentation
            "recency_score",
            "frequency_score",
            "monetary_score",
            "rfm_score",
            "customer_segment",
            "ltv_segment",
            "churn_risk",
            
            # Metadata
            "snapshot_date",
            "updated_timestamp"
        )
    )
    
    return result
