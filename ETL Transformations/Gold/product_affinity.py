"""Gold Layer: Product Affinity for Recommendations"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="product_affinity",
    comment="Product co-purchase patterns for recommendation models",
    table_properties={"quality": "gold", "domain": "ml_features"},
    cluster_by=["product_a", "product_b"]
)
@dp.expect_all({"valid_products": "product_a IS NOT NULL AND product_b IS NOT NULL"})
def product_affinity():
    """Product pairs purchased together with affinity metrics"""
    
    loyalty_txns = spark.read.table("shopsmart.silver.loyalty_transactions")
    
    # Products per transaction
    txn_products = loyalty_txns.select("transaction_id", "product_id", "member_id").distinct()
    
    # Self-join for product pairs in same transaction
    pairs = (
        txn_products.alias("a")
        .join(
            txn_products.alias("b"),
            (F.col("a.transaction_id") == F.col("b.transaction_id")) &
            (F.col("a.product_id") < F.col("b.product_id")),
            "inner"
        )
        .select(
            F.col("a.product_id").alias("product_a"),
            F.col("b.product_id").alias("product_b"),
            F.col("a.transaction_id").alias("transaction_id"),
            F.col("a.member_id").alias("member_id")
        )
    )
    
    # Aggregate co-purchase counts
    co_purchase = pairs.groupBy("product_a", "product_b").agg(
        F.count("transaction_id").alias("co_purchase_count"),
        F.countDistinct("member_id").alias("unique_customers")
    )
    
    # Individual product counts
    product_counts = loyalty_txns.groupBy("product_id").agg(
        F.countDistinct("transaction_id").alias("product_transactions")
    )
    
    # Join counts
    result = (
        co_purchase
        .join(product_counts.alias("pa"), F.col("product_a") == F.col("pa.product_id"), "left")
        .join(product_counts.alias("pb"), F.col("product_b") == F.col("pb.product_id"), "left")
        .select(
            "product_a", "product_b", "co_purchase_count", "unique_customers",
            F.col("pa.product_transactions").alias("product_a_txns"),
            F.col("pb.product_transactions").alias("product_b_txns")
        )
    )
    
    # Calculate affinity metrics
    return (
        result
        .withColumn("confidence_a_to_b", F.round(F.col("co_purchase_count") / F.col("product_a_txns"), 4))
        .withColumn("confidence_b_to_a", F.round(F.col("co_purchase_count") / F.col("product_b_txns"), 4))
        .withColumn("affinity_score", 
                    F.round((F.col("confidence_a_to_b") + F.col("confidence_b_to_a")) / 2, 4))
        .withColumn("recommendation_strength",
                    F.when(F.col("affinity_score") >= 0.3, "Strong")
                     .when(F.col("affinity_score") >= 0.1, "Moderate")
                     .otherwise("Weak"))
        .withColumn("created_timestamp", F.current_timestamp())
    )