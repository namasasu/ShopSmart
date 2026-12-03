from pyspark import pipelines as dp


@dp.table
def loyalty_members_snapshot():
    """Non-PII projection of the loyalty member data landed in staging by Fivetran.

    Reads the source table by name so the pipeline unit tests can mock it safely.
    Personal information (names, email, phone) intentionally stays out of this
    layer; only the fields needed for loyalty analytics are carried forward.
    """
    catalog = spark.conf.get("catalog", "shopsmart")
    staging_schema = spark.conf.get("staging_schema", "staging")
    return (
        spark.read.table(f"{catalog}.{staging_schema}.loyalty_members")
        .select("member_id", "date_joined", "loyalty_tier", "points_balance")
    )
