from databricks.sdk.runtime import spark
from pyspark.sql import DataFrame


def find_all_loyalty_members(
    catalog: str = "shopsmart", staging_schema: str = "staging"
) -> DataFrame:
    """Find all loyalty members in the ShopSmart staging layer (non-PII fields)."""
    return (
        spark.read.table(f"{catalog}.{staging_schema}.loyalty_members")
        .select("member_id", "date_joined", "loyalty_tier", "points_balance")
    )
