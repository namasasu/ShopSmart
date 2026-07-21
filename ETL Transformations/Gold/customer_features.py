"""Gold Layer: Customer Features for Churn and CLV Prediction"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="customer_features",
    comment="Customer RFM features for churn and CLV prediction",
    table_properties={"quality": "gold", "domain": "ml_features"},
    cluster_by=["member_id"]
)
@dp.expect_all({
    "valid_member": "member_id IS NOT NULL",
    "positive_transactions": "total_transactions > 0"
})
def customer_features():
    """Customer features: RFM metrics, transaction patterns, loyalty engagement"""
    
    loyalty_txns = spark.read.table("shopsmart.silver.loyalty_transactions")
    ref_date = loyalty_txns.agg(F.max("transaction_date")).collect()[0][0]
    
    features = loyalty_txns.groupBy("member_id", "customer_id", "loyalty_tier", "email").agg(
        # RFM Metrics
        F.datediff(F.lit(ref_date), F.max("transaction_date")).alias("recency_days"),
        F.count("transaction_id").alias("total_transactions"),
        F.sum("transaction_amount").alias("total_spend"),
        F.avg("transaction_amount").alias("avg_transaction_value"),
        F.stddev("transaction_amount").alias("stddev_transaction_value"),
        
        # Transaction Patterns
        F.min("transaction_date").alias("first_transaction_date"),
        F.max("transaction_date").alias("last_transaction_date"),
        F.countDistinct("product_id").alias("unique_products"),
        F.countDistinct("store_id").alias("unique_stores"),
        
        # Channel & Payment
        F.sum(F.when(F.col("channel") == "online", 1).otherwise(0)).alias("online_transactions"),
        F.sum(F.when(F.col("is_weekend"), 1).otherwise(0)).alias("weekend_transactions"),
        F.countDistinct("payment_method").alias("unique_payment_methods"),
        
        # Loyalty Engagement
        F.sum("points_earned").alias("lifetime_points_earned"),
        F.sum("points_redeemed").alias("lifetime_points_redeemed"),
        F.sum(F.when(F.col("points_redeemed") > 0, 1).otherwise(0)).alias("redemption_count"),
        F.max("current_points_balance").alias("current_points_balance"),
        F.min("membership_date").alias("membership_date"),
        
        # Recent Activity
        F.sum(F.when(F.datediff(F.lit(ref_date), F.col("transaction_date")) <= 30, 1).otherwise(0)).alias("transactions_last_30d"),
        F.sum(F.when(F.datediff(F.lit(ref_date), F.col("transaction_date")) <= 90, 1).otherwise(0)).alias("transactions_last_90d"),
        F.sum(F.when(F.datediff(F.lit(ref_date), F.col("transaction_date")) <= 30, F.col("transaction_amount")).otherwise(0)).alias("spend_last_30d"),
        F.sum(F.when(F.datediff(F.lit(ref_date), F.col("transaction_date")) <= 90, F.col("transaction_amount")).otherwise(0)).alias("spend_last_90d")
    )
    
    return (
        features
        .withColumn("customer_lifetime_days", F.datediff("last_transaction_date", "first_transaction_date"))
        .withColumn("avg_days_between_transactions", 
                    F.when(F.col("total_transactions") > 1, F.col("customer_lifetime_days") / (F.col("total_transactions") - 1)).otherwise(None))
        .withColumn("recency_score", F.expr("6 - ntile(5) OVER (ORDER BY recency_days)"))
        .withColumn("frequency_score", F.expr("ntile(5) OVER (ORDER BY total_transactions)"))
        .withColumn("monetary_score", F.expr("ntile(5) OVER (ORDER BY total_spend)"))
        .withColumn("rfm_score", F.col("recency_score") + F.col("frequency_score") + F.col("monetary_score"))
        .withColumn("online_preference_pct", F.round((F.col("online_transactions") / F.col("total_transactions")) * 100, 2))
        .withColumn("weekend_preference_pct", F.round((F.col("weekend_transactions") / F.col("total_transactions")) * 100, 2))
        .withColumn("redemption_rate_pct", F.round((F.col("redemption_count") / F.col("total_transactions")) * 100, 2))
        .withColumn("points_redemption_ratio", 
                    F.when(F.col("lifetime_points_earned") > 0, F.col("lifetime_points_redeemed") / F.col("lifetime_points_earned")).otherwise(0))
        .withColumn("is_at_risk", (F.col("recency_days") > 90) | (F.col("transactions_last_90d") == 0))
        .withColumn("is_dormant", F.col("recency_days") > 180)
        .withColumn("value_segment", 
                    F.when(F.col("rfm_score") >= 12, "Champions")
                     .when(F.col("rfm_score") >= 9, "Loyal")
                     .when(F.col("rfm_score") >= 6, "Potential")
                     .otherwise("At Risk"))
        .withColumn("avg_monthly_spend", 
                    F.when(F.col("customer_lifetime_days") > 0, F.col("total_spend") / (F.col("customer_lifetime_days") / 30.0)).otherwise(0))
        .withColumn("projected_12m_value", F.round(F.col("avg_monthly_spend") * 12, 2))
        .withColumn("feature_date", F.lit(ref_date))
        .withColumn("created_timestamp", F.current_timestamp())
    )