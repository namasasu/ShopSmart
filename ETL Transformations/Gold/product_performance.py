"""
Gold Layer: Product Performance Analytics

Purpose: Product-level performance metrics and inventory analytics
Source: silver.products, silver.transactions
Target: shopsmart.gold.product_performance

Features:
- Product sales performance metrics
- Inventory turnover analysis
- Channel-specific product performance
- Product ranking and popularity scores
- Stock health indicators
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

@dp.materialized_view(
    name="shopsmart.gold.product_performance",
    comment="Product-level sales and inventory performance analytics",
    table_properties={
        "quality": "gold",
        "domain": "product_analytics",
        "pipelines.autoOptimize.zOrderCols": "product_id,product_category"
    }
)
@dp.expect_all({
    "valid_product_id": "product_id IS NOT NULL",
    "non_negative_sales": "total_sales_qty >= 0 AND total_revenue >= 0"
})
def product_performance():
    """
    Create comprehensive product performance analytics.
    
    Metrics:
    - Sales volume and revenue by product
    - Channel preference (POS vs E-commerce)
    - Inventory turnover rate
    - Product ranking within category
    - Days since last sale
    - Stock-to-sales ratio
    """
    
    # Load silver tables
    products = spark.read.table("shopsmart.silver.products")
    transactions = spark.read.table("shopsmart.silver.transactions")
    
    # Aggregate transaction metrics per product
    product_sales = (
        transactions
        .filter(F.col("product_id").isNotNull())  # Only transactions with valid product IDs
        .groupBy("product_id")
        .agg(
            # Sales metrics
            F.count("transaction_id").alias("total_transactions"),
            F.sum("quantity").alias("total_sales_qty"),
            F.sum("transaction_amount").alias("total_revenue"),
            F.avg("transaction_amount").alias("avg_transaction_value"),
            
            # Channel breakdown
            F.sum(F.when(F.col("channel") == "POS", F.col("quantity")).otherwise(0)).alias("pos_sales_qty"),
            F.sum(F.when(F.col("channel") == "ECOMMERCE", F.col("quantity")).otherwise(0)).alias("ecommerce_sales_qty"),
            F.sum(F.when(F.col("channel") == "POS", F.col("transaction_amount")).otherwise(0)).alias("pos_revenue"),
            F.sum(F.when(F.col("channel") == "ECOMMERCE", F.col("transaction_amount")).otherwise(0)).alias("ecommerce_revenue"),
            
            # Temporal patterns
            F.max("transaction_date").alias("last_sale_date"),
            F.min("transaction_date").alias("first_sale_date"),
            F.countDistinct("customer_id").alias("unique_customers"),
            
            # Store distribution
            F.countDistinct("store_id").alias("stores_selling_product")
        )
    )
    
    # Join product master with sales metrics
    product_performance_base = (
        products
        .join(product_sales, "product_id", "left")
        # Handle products with no sales
        .fillna({
            "total_transactions": 0,
            "total_sales_qty": 0.0,
            "total_revenue": 0.0,
            "avg_transaction_value": 0.0,
            "pos_sales_qty": 0.0,
            "ecommerce_sales_qty": 0.0,
            "pos_revenue": 0.0,
            "ecommerce_revenue": 0.0,
            "unique_customers": 0,
            "stores_selling_product": 0
        })
    )
    
    # Calculate derived metrics
    current_date = F.current_date()
    
    # Window for category ranking
    category_window = Window.partitionBy("product_category").orderBy(F.desc("total_revenue"))
    
    result = (
        product_performance_base
        # Revenue per unit sold
        .withColumn("revenue_per_unit",
                   F.when(F.col("total_sales_qty") > 0,
                          F.col("total_revenue") / F.col("total_sales_qty"))
                    .otherwise(0))
        
        # Days since last sale (freshness indicator)
        .withColumn("days_since_last_sale",
                   F.when(F.col("last_sale_date").isNotNull(),
                          F.datediff(current_date, F.col("last_sale_date")))
                    .otherwise(9999))
        
        # Sales velocity (sales per day since first sale)
        .withColumn("days_on_sale",
                   F.when(F.col("first_sale_date").isNotNull(),
                          F.datediff(current_date, F.col("first_sale_date")) + 1)
                    .otherwise(1))
        .withColumn("sales_velocity",
                   F.col("total_sales_qty") / F.col("days_on_sale"))
        
        # Inventory turnover (simplified - actual turnover needs COGS)
        # Using stock_quantity / average daily sales as a proxy
        .withColumn("estimated_days_of_stock",
                   F.when((F.col("sales_velocity") > 0) & (F.col("stock_quantity") > 0),
                          F.col("stock_quantity") / F.col("sales_velocity"))
                    .otherwise(9999))
        
        # Stock-to-sales ratio
        .withColumn("stock_to_sales_ratio",
                   F.when(F.col("total_sales_qty") > 0,
                          F.col("stock_quantity") / F.col("total_sales_qty"))
                    .otherwise(None))
        
        # Channel preference
        .withColumn("preferred_sales_channel",
                   F.when(F.col("pos_sales_qty") > F.col("ecommerce_sales_qty"), "POS")
                    .when(F.col("ecommerce_sales_qty") > F.col("pos_sales_qty"), "ECOMMERCE")
                    .when((F.col("pos_sales_qty") > 0) & (F.col("ecommerce_sales_qty") > 0), "OMNICHANNEL")
                    .otherwise("NO_SALES"))
        
        # Category ranking
        .withColumn("category_rank", F.row_number().over(category_window))
        .withColumn("category_rank_pct",
                   F.percent_rank().over(category_window) * 100)
        
        # Product classification
        .withColumn("sales_performance_class",
                   F.when(F.col("category_rank_pct") <= 20, "Top Performer")
                    .when(F.col("category_rank_pct") <= 50, "Strong Performer")
                    .when(F.col("category_rank_pct") <= 80, "Average Performer")
                    .when(F.col("total_revenue") > 0, "Underperformer")
                    .otherwise("No Sales"))
        
        # Stock health indicator
        .withColumn("stock_status",
                   F.when(F.col("stock_quantity") <= 0, "Out of Stock")
                    .when(F.col("estimated_days_of_stock") <= 7, "Low Stock")
                    .when(F.col("estimated_days_of_stock") <= 30, "Adequate")
                    .when(F.col("estimated_days_of_stock") <= 90, "High Stock")
                    .when(F.col("estimated_days_of_stock") < 9999, "Excess Stock")
                    .otherwise("No Sales Data"))
        
        # Popularity score (0-100 based on multiple factors)
        .withColumn("popularity_score",
                   F.least(
                       F.lit(100),
                       (
                           (F.col("total_transactions") / F.greatest(F.col("days_on_sale"), F.lit(1)) * 10) +
                           (F.col("unique_customers") / F.greatest(F.col("days_on_sale"), F.lit(1)) * 20) +
                           (F.when(F.col("category_rank_pct") <= 20, 30)
                            .when(F.col("category_rank_pct") <= 50, 20)
                            .when(F.col("category_rank_pct") <= 80, 10)
                            .otherwise(5))
                       ).cast(IntegerType())
                   ))
        
        # Snapshot metadata
        .withColumn("snapshot_date", current_date)
        .withColumn("updated_timestamp", F.current_timestamp())
        
        .select(
            # Product identifiers
            "product_id",
            "product_name",
            "material_type",
            "material_group",
            "product_category",
            "base_unit_of_measure",
            
            # Location and inventory
            "plant_code",
            "stock_quantity",
            
            # Sales metrics
            "total_transactions",
            "total_sales_qty",
            "total_revenue",
            "avg_transaction_value",
            "revenue_per_unit",
            "unique_customers",
            "stores_selling_product",
            
            # Channel metrics
            "pos_sales_qty",
            "pos_revenue",
            "ecommerce_sales_qty",
            "ecommerce_revenue",
            "preferred_sales_channel",
            
            # Temporal metrics
            "first_sale_date",
            "last_sale_date",
            "days_since_last_sale",
            "days_on_sale",
            "sales_velocity",
            
            # Inventory analytics
            "estimated_days_of_stock",
            "stock_to_sales_ratio",
            "stock_status",
            
            # Rankings and classifications
            "category_rank",
            "category_rank_pct",
            "sales_performance_class",
            "popularity_score",
            
            # Metadata
            "snapshot_date",
            "updated_timestamp"
        )
    )
    
    return result
