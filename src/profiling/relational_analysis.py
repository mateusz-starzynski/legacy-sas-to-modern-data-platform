from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from source_metadata import source_tables, source_relationships

source_dir = "data/raw/berka/berka-dataset-master"

# Read a Berka source file using an explicit schema
def read_source_table(
    spark: SparkSession,
    path: str,
    schema: StructType
):
    # Source data reader
    df = (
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
    return df

def profile_table(df, primary_key):
    null_metrics = []
    for column in df.columns:
        null_metrics.append((F.count("*") - F.count(column)).alias(f"null_{column}"))
    df_metrics = df.agg(
        F.count("*").alias("total_records"),
        F.count(primary_key).alias("non_null_keys"),
        F.countDistinct(primary_key).alias("distinct_keys"),
        (F.count("*") - F.count(primary_key)).alias("null_keys"),
        (F.count(primary_key) - F.countDistinct(primary_key)).alias("excess_duplicate_records"),
        *null_metrics,
            )
    return df_metrics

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

    df_join = filtered_child_df.join(
        parent_df,
        filtered_child_df[foreign_key] == parent_df[primary_key],
        "left_anti",
    )

    return df_join

def main():
    spark = (
        SparkSession.builder
        .appName("Berka - Relational Analysis")
        .getOrCreate()
    )

    try:
        dataframes = {}
        for table_name, metadata in source_tables.items():
            print(f"\nTable: {table_name}")
            print(f"Primary key: {metadata['primary_key']}")
            
            df = read_source_table(
                spark,
                f"{source_dir}/{metadata["file_name"]}",
                metadata["schema"],
            )
            dataframes[table_name] = df

            #table_metrics = profile_table(df, metadata["primary_key"])
            #table_metrics.show(vertical=True)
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

            print(f"\nForeign key: {child_table}.{foreign_key} -> {parent_table}.{primary_key}")
            print(f"Orphan records: {orphan_records}")
            print(f"Referential integrity: {status}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()