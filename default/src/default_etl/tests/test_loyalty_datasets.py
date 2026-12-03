"""Unit tests for the default_etl pipeline.

Covers the two ShopSmart loyalty datasets:
- loyalty_members_snapshot: non-PII projection of the staging loyalty_members table.
- loyalty_tier_summary: member count and total points per loyalty tier.
"""

from pyspark.pipelines.testing import TestPipeline

test_pipeline = TestPipeline.active()


def seed_loyalty_members(test_spark, rows_sql):
    """Replace the staging source table shopsmart.staging.loyalty_members with test rows.

    Table operations by name are isolated by the test framework, so the real
    staging table is never touched.
    """
    test_spark.sql(
        """
        CREATE OR REPLACE TABLE shopsmart.staging.loyalty_members (
            member_id STRING,
            date_joined STRING,
            loyalty_tier STRING,
            points_balance STRING
        )
        """
    )
    test_spark.sql(f"INSERT INTO shopsmart.staging.loyalty_members VALUES {rows_sql}")


def test_loyalty_members_snapshot_loads_source_rows(test_spark):
    """loyalty_members_snapshot carries every member's non-PII fields intact."""
    seed_loyalty_members(
        test_spark,
        """
        ('M001', '2026-01-05', 'Bronze', '150'),
        ('M002', '2026-02-11', 'Silver', '900'),
        ('M003', '2026-03-20', 'Bronze', '50')
        """
    )

    status = test_pipeline.run(test_spark)
    assert status.is_success, f"Pipeline run failed: {status.error_message}"

    members = test_spark.sql(
        """
        SELECT member_id, loyalty_tier, points_balance
        FROM shopsmart.tatendanamasasu514.loyalty_members_snapshot
        ORDER BY member_id
        """
    ).collect()
    assert [(row.member_id, row.loyalty_tier, row.points_balance) for row in members] == [
        ("M001", "Bronze", "150"),
        ("M002", "Silver", "900"),
        ("M003", "Bronze", "50"),
    ]


def test_loyalty_tier_summary_aggregates_by_tier(test_spark):
    """loyalty_tier_summary counts members and sums points per tier."""
    seed_loyalty_members(
        test_spark,
        """
        ('M001', '2026-01-05', 'Bronze', '150'),
        ('M002', '2026-02-11', 'Silver', '900'),
        ('M003', '2026-03-20', 'Bronze', '50'),
        ('M004', '2026-04-02', 'Gold', '2500'),
        ('M005', '2026-04-15', 'Bronze', '300')
        """
    )

    status = test_pipeline.run(test_spark)
    assert status.is_success, f"Pipeline run failed: {status.error_message}"

    summary = test_spark.sql(
        """
        SELECT loyalty_tier, member_count, total_points
        FROM shopsmart.tatendanamasasu514.loyalty_tier_summary
        ORDER BY loyalty_tier
        """
    ).collect()
    assert [(row.loyalty_tier, row.member_count, row.total_points) for row in summary] == [
        ("Bronze", 3, 500),
        ("Gold", 1, 2500),
        ("Silver", 1, 900),
    ]
