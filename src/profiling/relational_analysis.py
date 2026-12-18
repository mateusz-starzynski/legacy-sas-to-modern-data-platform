
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from source_metadata import source_tables, source_relationships


SOURCE_DIR = (
    Path(__file__).resolve().parents[2]
    / "data/raw/berka/berka-dataset-master"
)


def read_source_table(
    spark: SparkSession,
    path: str,
    schema: StructType,
) -> DataFrame:
    """Read a Berka source file using an explicit schema."""

    return (
        spark.read.options(
            delimiter=";",
            header=True,
            encoding="UTF-8",
            mode="FAILFAST",
            enforceSchema=False,
        )
        .schema(schema)
        .csv(path)
    )


def profile_table(
    df: DataFrame,
    primary_key: str,
) -> DataFrame:
    """Calculate primary key and column-level null metrics."""

    null_metrics = [
        (F.count("*") - F.count(column)).alias(f"null_{column}")
        for column in df.columns
    ]

    return df.agg(
        F.count("*").alias("total_records"),
        F.count(primary_key).alias("non_null_keys"),
        F.countDistinct(primary_key).alias("distinct_keys"),
        (F.count("*") - F.count(primary_key)).alias("null_keys"),
        (
            F.count(primary_key) - F.countDistinct(primary_key)
        ).alias("excess_duplicate_records"),
        *null_metrics,
    )


def validate_foreign_key(
    child_df: DataFrame,
    parent_df: DataFrame,
    foreign_key: str,
    primary_key: str,
) -> DataFrame:
    """Identify non-null foreign keys without a matching parent record."""

    filtered_child_df = child_df.filter(
        F.col(foreign_key).isNotNull()
    )

    return filtered_child_df.join(
        parent_df,
        filtered_child_df[foreign_key] == parent_df[primary_key],
        "left_anti",
    )


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Berka - Relational Analysis")
        .getOrCreate()
    )

    try:
        dataframes = {}

        # Source data loading and primary key profiling
        for table_name, metadata in source_tables.items():

            print(f"\nTable: {table_name}")
            print(f"Primary key: {metadata['primary_key']}")

            df = read_source_table(
                spark,
                str(SOURCE_DIR / metadata["file_name"]),
                metadata["schema"],
            )

            dataframes[table_name] = df

            table_metrics = profile_table(
                df,
                metadata["primary_key"],
            )

            table_metrics.show(vertical=True)

        # Foreign key validation
        for relationship in source_relationships:

            child_table = relationship["child_table"]
            parent_table = relationship["parent_table"]
            foreign_key = relationship["foreign_key"]
            primary_key = relationship["primary_key"]

            orphan_df = validate_foreign_key(
                dataframes[child_table],
                dataframes[parent_table],
                foreign_key,
                primary_key,
            )

            orphan_records = orphan_df.count()

            status = "PASS" if orphan_records == 0 else "FAIL"

            print(
                f"\nForeign key: "
                f"{child_table}.{foreign_key} -> "
                f"{parent_table}.{primary_key}"
            )
            print(f"Orphan records: {orphan_records}")
            print(f"Referential integrity: {status}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
