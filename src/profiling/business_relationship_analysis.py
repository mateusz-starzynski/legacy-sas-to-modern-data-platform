
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from relational_analysis import SOURCE_DIR, read_source_table
from source_metadata import source_tables


def analyze_account_cardinality(
    df_account: DataFrame,
    df_disp: DataFrame,
) -> DataFrame:
    """Calculate the distribution of dispositions per account."""

    dispositions_per_account = (
        df_disp.groupBy("account_id")
        .agg(F.count("*").alias("disposition_count"))
    )

    return (
        df_account.select("account_id")
        .join(dispositions_per_account, "account_id", "left")
        .fillna(0, subset=["disposition_count"])
        .groupBy("disposition_count")
        .agg(F.count("*").alias("account_count"))
        .orderBy("disposition_count")
    )


def analyze_client_cardinality(
    df_client: DataFrame,
    df_disp: DataFrame,
) -> DataFrame:
    """Calculate the distribution of dispositions per client."""

    dispositions_per_client = (
        df_disp.groupBy("client_id")
        .agg(F.count("*").alias("disposition_count"))
    )

    return (
        df_client.select("client_id")
        .join(dispositions_per_client, "client_id", "left")
        .fillna(0, subset=["disposition_count"])
        .groupBy("disposition_count")
        .agg(F.count("*").alias("client_count"))
        .orderBy("disposition_count")
    )


def validate_account_ownership(
    df_account: DataFrame,
    df_disp: DataFrame,
) -> DataFrame:
    """Identify accounts without exactly one owner."""

    owners_per_account = (
        df_disp.groupBy("account_id")
        .agg(
            F.sum(
                F.when(F.col("type") == "OWNER", 1)
                .otherwise(0)
            ).alias("owner_count")
        )
    )

    return (
        df_account.select("account_id")
        .join(owners_per_account, "account_id", "left")
        .fillna(0, subset=["owner_count"])
        .filter(F.col("owner_count") != 1)
    )


def calculate_transaction_metrics(
    df: DataFrame,
    scenario: str,
) -> DataFrame:
    """Calculate transaction reconciliation metrics."""

    return df.agg(
        F.lit(scenario).alias("scenario"),
        F.count("*").alias("record_count"),
        F.countDistinct("trans_id").alias("distinct_transactions"),
        F.sum("amount").alias("total_amount"),
    )


def analyze_join_fanout(
    df_trans: DataFrame,
    df_disp: DataFrame,
) -> DataFrame:
    """Compare unfiltered and owner-only transaction joins."""

    df_owners = df_disp.filter(F.col("type") == "OWNER")

    # Scenario 1: Original transactions
    original_metrics = calculate_transaction_metrics(
        df_trans,
        "Original transactions",
    )

    # Scenario 2: Join with all dispositions
    df_all_dispositions = df_trans.join(
        df_disp.select("account_id", "client_id"),
        "account_id",
        "inner",
    )

    all_dispositions_metrics = calculate_transaction_metrics(
        df_all_dispositions,
        "All dispositions",
    )

    # Scenario 3: Join with account owners only
    df_owner_transactions = df_trans.join(
        df_owners.select("account_id", "client_id"),
        "account_id",
        "inner",
    )

    owner_metrics = calculate_transaction_metrics(
        df_owner_transactions,
        "Owners only",
    )

    return (
        original_metrics
        .unionByName(all_dispositions_metrics)
        .unionByName(owner_metrics)
    )


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Berka - Business Relationship Analysis")
        .getOrCreate()
    )

    try:
        dataframes = {}

        # Load only the tables required for business analysis
        required_tables = [
            "account",
            "client",
            "disp",
            "trans",
        ]

        for table_name in required_tables:

            metadata = source_tables[table_name]

            dataframes[table_name] = read_source_table(
                spark,
                str(SOURCE_DIR / metadata["file_name"]),
                metadata["schema"],
            )

        df_account = dataframes["account"]
        df_client = dataframes["client"]
        df_disp = dataframes["disp"]
        df_trans = dataframes["trans"]

        # Account cardinality
        print("\n=== Account Cardinality ===")

        analyze_account_cardinality(
            df_account,
            df_disp,
        ).show()

        # Client cardinality
        print("\n=== Client Cardinality ===")

        analyze_client_cardinality(
            df_client,
            df_disp,
        ).show()

        # Account ownership
        print("\n=== Account Ownership Violations ===")

        validate_account_ownership(
            df_account,
            df_disp,
        ).show()

        # Join fan-out analysis
        print("\n=== Join Fan-out Analysis ===")

        analyze_join_fanout(
            df_trans,
            df_disp,
        ).show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
