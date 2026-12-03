from pyspark.sql import DataFrame
from default import loyalty


def test_find_all_loyalty_members():
    results = loyalty.find_all_loyalty_members()
    assert results.count() > 5
