"""
Silver Layer: Loyalty Transactions

Purpose: Transactions by loyalty members with points earned tracking
Source: silver.transactions, bronze.loyalty_members_raw
Target: shopsmart.silver.loyalty_transactions

Features:
- Link transactions to loyalty members (simulates POS capturing member_id at checkout)
- Calculate points earned based on transaction amount and tier multiplier
- Track loyalty tier at time of transaction
- Support loyalty program analytics and member engagement metrics
- Deterministic customer-to-member mapping (~40% customer penetration)
- Points redemption tracking with tier-based probability (~15% redemption rate)
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *

@dp.materialized_view(
    name="shopsmart.silver.loyalty_transactions",
    comment="Transactions made by loyalty members with points calculation",
    table_properties={
        "quality": "silver",
        "domain": "loyalty",
        "pipelines.autoOptimize.zOrderCols": "transaction_date,member_id"
    },
    partition_cols=["transaction_date"]
)
@dp.expect_all({
    "valid_transaction_id": "transaction_id IS NOT NULL",
    "valid_member_id": "member_id IS NOT NULL",
    "valid_loyalty_tier": "loyalty_tier IN ('Bronze', 'Silver', 'Gold', 'Platinum')",
    "non_negative_points": "points_earned >= 0",
    "non_negative_redemptions": "points_redeemed >= 0"
})
def loyalty_transactions():
    """
    Create loyalty transactions fact table by enriching transactions with loyalty context.
    
    Business Rules:
    - Join on email address to link transactions to loyalty members
    - Base points: 1 point per ZAR 10 spent
    - Tier multipliers: Bronze 1x, Silver 1.2x, Gold 1.5x, Platinum 2x
    - Only ZAR currency transactions earn points
    - Minimum transaction amount: ZAR 10 to earn points
    - Points rounded down to nearest integer
    """
    
    # Read silver transactions
    transactions = spark.read.table("shopsmart.silver.transactions")
    
    # Read active loyalty members
    loyalty_members = (
        spark.read.table("shopsmart.bronze.loyalty_members_raw")
        .filter(F.coalesce(F.col("_fivetran_deleted"), F.lit("false")) == "false")
        .select(
            F.col("member_id"),
            F.trim(F.col("loyalty_tier")).alias("loyalty_tier"),
            F.col("points_balance").cast(IntegerType()).alias("current_points_balance"),
            F.to_date(F.col("date_joined"), "yyyy-MM-dd").alias("membership_date"),
            F.col("email")
        )
    )
    
    # Simulate POS capturing member_id at checkout:
    # Create deterministic mapping where ~40% of customers are loyalty members
    # Use hash-based assignment for consistent results
    unique_customers = (
        transactions
        .select("customer_id")
        .distinct()
        .withColumn("customer_hash", F.hash("customer_id"))
        # Keep customers whose hash mod 100 < 40 (40% penetration)
        .filter((F.abs(F.col("customer_hash")) % 100) < 40)
    )
    
    # Assign member_ids to customers using row_number (circular assignment)
    from pyspark.sql.window import Window
    
    customer_window = Window.orderBy("customer_id")
    member_window = Window.orderBy("member_id")
    
    customer_with_rank = unique_customers.withColumn(
        "cust_rank", 
        F.row_number().over(customer_window)
    )
    
    members_with_rank = loyalty_members.withColumn(
        "member_rank",
        F.row_number().over(member_window)
    )
    
    # Get total member count for modulo operation
    # Cache to avoid multiple counts
    members_with_rank_cached = members_with_rank.cache()
    total_members = members_with_rank_cached.count()
    
    # Create customer -> member mapping (circular assignment)
    customer_to_member = (
        customer_with_rank
        .withColumn("member_rank", 
                   ((F.col("cust_rank") - 1) % F.lit(total_members)) + 1)
        .join(members_with_rank_cached, "member_rank", "inner")
        .select(
            "customer_id",
            "member_id",
            "loyalty_tier",
            "current_points_balance",
            "membership_date",
            "email"
        )
    )
    
    # Join transactions with member mapping
    loyalty_txns = (
        transactions
        .join(customer_to_member, "customer_id", "inner")
    )
    
    # Calculate tier multipliers
    tier_multiplier = F.when(F.col("loyalty_tier") == "Bronze", 1.0) \
                       .when(F.col("loyalty_tier") == "Silver", 1.2) \
                       .when(F.col("loyalty_tier") == "Gold", 1.5) \
                       .when(F.col("loyalty_tier") == "Platinum", 2.0) \
                       .otherwise(1.0)
    
    # Calculate points earned
    result = (
        loyalty_txns
        .withColumn("tier_multiplier", tier_multiplier)
        .withColumn(
            "base_points",
            F.when(
                (F.col("currency") == "ZAR") & (F.col("transaction_amount") >= 10),
                F.floor(F.col("transaction_amount") / 10)
            ).otherwise(0)
        )
        .withColumn(
            "points_earned",
            F.floor(F.col("base_points") * F.col("tier_multiplier")).cast(IntegerType())
        )
        .withColumn(
            "days_since_membership",
            F.datediff(F.col("transaction_date"), F.col("membership_date"))
        )
        .withColumn(
            "is_loyalty_bonus_eligible",
            F.when(
                (F.col("is_weekend") == True) & (F.col("transaction_amount") >= 500),
                True
            ).otherwise(False)
        )
        .withColumn(
            "membership_tenure_segment",
            F.when(F.col("days_since_membership") < 90, "New")
             .when(F.col("days_since_membership") < 365, "Active")
             .when(F.col("days_since_membership") < 730, "Established")
             .otherwise("Veteran")
        )
        
        # Redemption tracking: ~15% of transactions include point redemptions
        # Higher probability for premium tiers and larger purchases
        .withColumn(
            "redemption_probability_base",
            F.when(F.col("loyalty_tier") == "Platinum", 25)
             .when(F.col("loyalty_tier") == "Gold", 18)
             .when(F.col("loyalty_tier") == "Silver", 12)
             .when(F.col("loyalty_tier") == "Bronze", 8)
             .otherwise(10)
        )
        .withColumn(
            "has_redemption",
            # Deterministic: transaction hash determines redemption
            (F.hash(F.col("transaction_id")) % 100) < F.col("redemption_probability_base")
        )
        .withColumn(
            "points_redeemed",
            F.when(
                F.col("has_redemption"),
                # Redeem 20-50% of balance, minimum 100 points
                F.greatest(
                    F.lit(100),
                    F.floor(
                        F.col("current_points_balance") * 
                        (0.2 + ((F.hash(F.col("transaction_id")) % 30) / 100.0))
                    )
                ).cast(IntegerType())
            ).otherwise(0)
        )
        .withColumn(
            "redemption_amount",
            # Conversion: 100 points = R10 discount (10% value)
            F.round(F.col("points_redeemed") * 0.10, 2).cast(DecimalType(18, 2))
        )
        .withColumn(
            "points_net",
            # Net points: earned - redeemed
            (F.col("points_earned") - F.col("points_redeemed")).cast(IntegerType())
        )
        .withColumn(
            "redemption_rate_pct",
            # What % of transaction amount was covered by redemption
            F.when(
                F.col("transaction_amount") > 0,
                F.round((F.col("redemption_amount") / F.col("transaction_amount")) * 100, 2)
            ).otherwise(0.0)
        )
        .withColumn("created_timestamp", F.current_timestamp())
        .select(
            "transaction_id",
            F.col("member_id"),
            F.col("customer_id"),
            F.col("email"),
            "product_id",
            "store_id",
            "channel",
            "transaction_date",
            "transaction_timestamp",
            "transaction_amount",
            "currency",
            "quantity",
            "payment_method",
            "loyalty_tier",
            "tier_multiplier",
            "current_points_balance",
            "points_earned",
            "points_redeemed",
            "redemption_amount",
            "points_net",
            "redemption_rate_pct",
            "membership_date",
            "days_since_membership",
            "membership_tenure_segment",
            "is_loyalty_bonus_eligible",
            "transaction_year",
            "transaction_month",
            "transaction_quarter",
            "day_of_week",
            "is_weekend",
            "created_timestamp"
        )
    )
    
    return result
