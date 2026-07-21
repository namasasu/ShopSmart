"""
Gold Layer: Daily Sales Aggregations

Purpose: Daily sales performance metrics across channels, stores, and products
Source: silver.transactions, silver.products
Target: shopsmart.gold.sales_daily_agg

Features:
- Daily revenue and transaction counts by dimension
- Channel performance comparison
- Product category performance
- Store-level metrics
- Period-over-period comparisons (DoD, WoW, MoM)
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

@dp.materialized_view(
    name="shopsmart.gold.sales_daily_agg",
    comment="Daily sales performance metrics aggregated by date, channel, store, and product category",
    table_properties={
        "quality": "gold",
        "domain": "sales_analytics",
        "pipelines.autoOptimize.zOrderCols": "transaction_date,channel"
    },
    partition_cols=["transaction_date"]
)
@dp.expect_all({
    "valid_date": "transaction_date IS NOT NULL",
    "non_negative_revenue": "daily_revenue >= 0",
    "non_negative_transactions": "transaction_count >= 0"
})
def sales_daily_agg():
    """
    Create daily sales aggregations with multi-dimensional analysis.
    
    Dimensions:
    - Date (with year, month, quarter, day_of_week)
    - Channel (POS, ECOMMERCE)
    - Store
    - Product Category
    
    Metrics:
    - Revenue (total, average per transaction)
    - Transaction counts
    - Unique customers
    - Items sold
    - Average basket value
    """
    
    # Load silver tables
    transactions = spark.read.table("shopsmart.silver.transactions")
    products = spark.read.table("shopsmart.silver.products")
    
    # Enrich transactions with product category
    enriched_transactions = (
        transactions
        .join(
            products.select("product_id", "product_category"),
            "product_id",
            "left"
        )
        .withColumn("product_category", 
                   F.coalesce(F.col("product_category"), F.lit("Unknown")))
    )
    
    # Aggregate by date, channel, store, and product category
    daily_agg = (
        enriched_transactions
        .groupBy(
            "transaction_date",
            "transaction_year",
            "transaction_month",
            "transaction_quarter",
            "day_of_week",
            "is_weekend",
            "channel",
            "store_id",
            "product_category"
        )
        .agg(
            # Revenue metrics
            F.sum("transaction_amount").alias("daily_revenue"),
            F.avg("transaction_amount").alias("avg_transaction_value"),
            F.min("transaction_amount").alias("min_transaction_value"),
            F.max("transaction_amount").alias("max_transaction_value"),
            
            # Count metrics
            F.count("transaction_id").alias("transaction_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
            
            # Item metrics
            F.sum("quantity").alias("total_items_sold"),
            F.avg("quantity").alias("avg_items_per_transaction"),
            
            # Currency mix (for multi-currency analysis)
            F.collect_set("currency").alias("currencies_used")
        )
    )
    
    # Calculate period-over-period growth metrics using window functions
    # Day-over-Day window (lag requires just partitionBy and orderBy, no rowsBetween)
    dod_window = (
        Window
        .partitionBy("channel", "store_id", "product_category")
        .orderBy("transaction_date")
    )
    
    # Week-over-Week window (lag 7 days prior)
    wow_window = (
        Window
        .partitionBy("channel", "store_id", "product_category")
        .orderBy("transaction_date")
    )
    
    # Rolling average window (last 7 days including current)
    rolling_window = (
        Window
        .partitionBy("channel", "store_id", "product_category")
        .orderBy("transaction_date")
        .rowsBetween(-6, 0)
    )
    
    # Add derived metrics and comparisons
    result = (
        daily_agg
        # Average basket value (revenue per customer visit)
        .withColumn("avg_basket_value",
                   F.when(F.col("unique_customers") > 0,
                          F.col("daily_revenue") / F.col("unique_customers"))
                    .otherwise(0))
        
        # Revenue per item sold
        .withColumn("revenue_per_item",
                   F.when(F.col("total_items_sold") > 0,
                          F.col("daily_revenue") / F.col("total_items_sold"))
                    .otherwise(0))
        
        # Day-over-Day metrics (lag without rowsBetween)
        .withColumn("prev_day_revenue", F.lag("daily_revenue", 1).over(dod_window))
        .withColumn("dod_revenue_change",
                   F.when(F.col("prev_day_revenue").isNotNull() & (F.col("prev_day_revenue") > 0),
                          ((F.col("daily_revenue") - F.col("prev_day_revenue")) / F.col("prev_day_revenue")) * 100)
                    .otherwise(None))
        
        # Week-over-Week metrics (lag 7 periods)
        .withColumn("prev_week_revenue", F.lag("daily_revenue", 7).over(wow_window))
        .withColumn("wow_revenue_change",
                   F.when(F.col("prev_week_revenue").isNotNull() & (F.col("prev_week_revenue") > 0),
                          ((F.col("daily_revenue") - F.col("prev_week_revenue")) / F.col("prev_week_revenue")) * 100)
                    .otherwise(None))
        
        # Rolling averages (7-day)
        .withColumn("revenue_7day_avg",
                   F.avg("daily_revenue").over(rolling_window))
        
        # Performance indicators
        .withColumn("is_above_7day_avg",
                   F.col("daily_revenue") > F.col("revenue_7day_avg"))
        
        # Day type classification
        .withColumn("day_type",
                   F.when(F.col("day_of_week") == 1, "Sunday")
                    .when(F.col("day_of_week") == 2, "Monday")
                    .when(F.col("day_of_week") == 3, "Tuesday")
                    .when(F.col("day_of_week") == 4, "Wednesday")
                    .when(F.col("day_of_week") == 5, "Thursday")
                    .when(F.col("day_of_week") == 6, "Friday")
                    .when(F.col("day_of_week") == 7, "Saturday")
                    .otherwise("Unknown"))
        
        # Snapshot metadata
        .withColumn("updated_timestamp", F.current_timestamp())
        
        .select(
            # Date dimensions
            "transaction_date",
            "transaction_year",
            "transaction_month",
            "transaction_quarter",
            "day_of_week",
            "day_type",
            "is_weekend",
            
            # Business dimensions
            "channel",
            "store_id",
            "product_category",
            
            # Core metrics
            "daily_revenue",
            "transaction_count",
            "unique_customers",
            "total_items_sold",
            
            # Calculated metrics
            "avg_transaction_value",
            "avg_basket_value",
            "avg_items_per_transaction",
            "revenue_per_item",
            "min_transaction_value",
            "max_transaction_value",
            
            # Period-over-period comparisons
            "prev_day_revenue",
            "dod_revenue_change",
            "prev_week_revenue",
            "wow_revenue_change",
            "revenue_7day_avg",
            "is_above_7day_avg",
            
            # Metadata
            "currencies_used",
            "updated_timestamp"
        )
    )
    
    return result
