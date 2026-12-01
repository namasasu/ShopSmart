"""Unit tests for the default_etl pipeline.

Covers the two sample datasets:
- sample_trips_default: loads every row from samples.nyctaxi.trips unchanged.
- sample_zones_default: aggregates total fare_amount per pickup_zip.
"""

from pyspark.pipelines.testing import TestPipeline, test_spark

test_pipeline = TestPipeline.active()


def seed_trips(test_spark, rows_sql):
    """Replace the external source table samples.nyctaxi.trips with test rows."""
    test_spark.sql(
        """
        CREATE OR REPLACE TABLE samples.nyctaxi.trips (
            pickup_zip INT,
            fare_amount DOUBLE
        )
        """
    )
    test_spark.sql(f"INSERT INTO samples.nyctaxi.trips VALUES {rows_sql}")


def test_sample_trips_loads_all_source_rows(test_spark):
    """sample_trips_default loads every source row with values intact."""
    seed_trips(
        test_spark,
        """
        (10001, 10.0), (10002, 25.5), (10003, 5.0)
        """
    )

    status = test_pipeline.run(test_spark)
    assert status.is_success, f"Pipeline run failed: {status.error_message}"

    trips = test_spark.sql(
        """
        SELECT pickup_zip, fare_amount
        FROM shopsmart.tatendanamasasu514.sample_trips_default
        ORDER BY pickup_zip
        """
    ).collect()
    assert [(row.pickup_zip, row.fare_amount) for row in trips] == [
        (10001, 10.0),
        (10002, 25.5),
        (10003, 5.0),
    ]


def test_sample_zones_aggregates_total_fare_by_zip(test_spark):
    """sample_zones_default sums fare_amount per pickup_zip, one row per zip."""
    seed_trips(
        test_spark,
        """
        (10001, 10.0), (10001, 12.5), (10002, 25.5), (10003, 5.0), (10003, 7.5)
        """
    )

    status = test_pipeline.run(test_spark)
    assert status.is_success, f"Pipeline run failed: {status.error_message}"

    zones = test_spark.sql(
        """
        SELECT pickup_zip, total_fare
        FROM shopsmart.tatendanamasasu514.sample_zones_default
        ORDER BY pickup_zip
        """
    ).collect()
    assert [(row.pickup_zip, row.total_fare) for row in zones] == [
        (10001, 22.5),
        (10002, 25.5),
        (10003, 12.5),
    ]
