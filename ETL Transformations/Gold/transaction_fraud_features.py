"""Gold Layer: Transaction Fraud Features"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.materialized_view(
    name="transaction_fraud_features",
    comment="Transaction features for fraud detection models",
    table_properties={"quality": "gold", "domain": "ml_features"},
    cluster_by=["transaction_id"]
)
@dp.expect_all({"valid_transaction": "transaction_id IS NOT NULL"})
def transaction_fraud_features():
    """Transaction-level fraud indicators: velocity, anomalies, historical patterns"""
    
    loyalty_txns = spark.read.table("shopsmart.silver.loyalty_transactions")
    
    # Window specs for velocity calculations
    member_window_1h = Window.partitionBy("member_id").orderBy("transaction_timestamp").rangeBetween(-3600, 0)
    member_window_1d = Window.partitionBy("member_id").orderBy("transaction_timestamp").rangeBetween(-86400, 0)
    member_window_7d = Window.partitionBy("member_id").orderBy("transaction_timestamp").rangeBetween(-604800, 0)
    
    # Add Unix timestamp for window calculations
    txns_with_ts = loyalty_txns.withColumn(
        "transaction_timestamp",
        F.unix_timestamp("transaction_date")
    )
    
    # Calculate velocity metrics
    velocity_features = (
        txns_with_ts
        .withColumn("transactions_last_1h", F.count("transaction_id").over(member_window_1h))
        .withColumn("transactions_last_1d", F.count("transaction_id").over(member_window_1d))
        .withColumn("transactions_last_7d", F.count("transaction_id").over(member_window_7d))
        .withColumn("spend_last_1h", F.sum("transaction_amount").over(member_window_1h))
        .withColumn("spend_last_1d", F.sum("transaction_amount").over(member_window_1d))
        .withColumn("spend_last_7d", F.sum("transaction_amount").over(member_window_7d))
    )
    
    # Get customer historical statistics
    customer_stats = loyalty_txns.groupBy("member_id").agg(
        F.avg("transaction_amount").alias("member_avg_amount"),
        F.stddev("transaction_amount").alias("member_stddev_amount"),
        F.max("transaction_amount").alias("member_max_amount"),
        F.count("transaction_id").alias("member_total_transactions"),
        F.countDistinct("store_id").alias("member_unique_stores"),
        F.countDistinct("payment_method").alias("member_unique_payment_methods")
    )
    
    # Join with customer stats
    enriched = velocity_features.join(customer_stats, "member_id", "left")
    
    # Calculate anomaly scores and fraud indicators
    return (
        enriched
        .withColumn(
            "amount_zscore",
            F.when(
                F.col("member_stddev_amount") > 0,
                (F.col("transaction_amount") - F.col("member_avg_amount")) / F.col("member_stddev_amount")
            ).otherwise(0)
        )
        .withColumn(
            "is_amount_anomaly",
            F.abs(F.col("amount_zscore")) > 3
        )
        .withColumn(
            "is_high_velocity_1h",
            F.col("transactions_last_1h") > 5
        )
        .withColumn(
            "is_high_velocity_1d",
            F.col("transactions_last_1d") > 20
        )
        .withColumn(
            "is_unusual_time",
            (F.hour("transaction_date") < 6) | (F.hour("transaction_date") > 23)
        )
        .withColumn(
            "is_first_time_store",
            F.col("member_total_transactions") > 10
        )
        .withColumn(
            "velocity_score",
            F.round(
                (F.col("transactions_last_1h") / 10.0) * 0.4 +
                (F.col("transactions_last_1d") / 50.0) * 0.3 +
                (F.when(F.col("is_amount_anomaly"), 1).otherwise(0)) * 0.3,
                4
            )
        )
        .withColumn(
            "fraud_risk_score",
            F.round(
                F.col("velocity_score") * 0.4 +
                (F.when(F.col("is_unusual_time"), 0.3).otherwise(0)) * 0.3 +
                (F.abs(F.col("amount_zscore")) / 10.0) * 0.3,
                4
            )
        )
        .withColumn(
            "fraud_risk_category",
            F.when(F.col("fraud_risk_score") >= 0.7, "High")
             .when(F.col("fraud_risk_score") >= 0.4, "Medium")
             .otherwise("Low")
        )
        .withColumn("created_timestamp", F.current_timestamp())
        .select(
            "transaction_id", "member_id", "transaction_date", "transaction_amount",
            "transactions_last_1h", "transactions_last_1d", "transactions_last_7d",
            "spend_last_1h", "spend_last_1d", "spend_last_7d",
            "amount_zscore", "is_amount_anomaly", "is_high_velocity_1h", "is_high_velocity_1d",
            "is_unusual_time", "velocity_score", "fraud_risk_score", "fraud_risk_category",
            "created_timestamp"
        )
    )