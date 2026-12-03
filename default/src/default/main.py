import argparse
from databricks.sdk.runtime import spark
from default import loyalty


def main():
    # Process command-line arguments
    parser = argparse.ArgumentParser(
        description="Databricks job with catalog and schema parameters",
    )
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--staging-schema", default="staging")
    args = parser.parse_args()

    # Set the default catalog and schema
    spark.sql(f"USE CATALOG `{args.catalog}`")
    spark.sql(f"USE SCHEMA `{args.schema}`")

    # Preview the ShopSmart loyalty members from the staging layer
    loyalty.find_all_loyalty_members(args.catalog, args.staging_schema).show(5)


if __name__ == "__main__":
    main()
