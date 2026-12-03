from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, sum


@dp.table
def loyalty_tier_summary():
    """Member count and total loyalty points per tier."""
    return (
        spark.read.table("loyalty_members_snapshot")
        .groupBy(col("loyalty_tier"))
        .agg(
            count("*").alias("member_count"),
            sum(col("points_balance").cast("long")).alias("total_points"),
        )
    )
