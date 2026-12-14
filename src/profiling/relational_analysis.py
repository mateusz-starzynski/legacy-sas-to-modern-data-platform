from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

spark = SparkSession.builder.appName("Berka - Relational Analysis").getOrCreate()
# A CSV dataset is pointed to by path.
# The path can be either a single CSV file or a directory of CSV files
path = "data/raw/berka/berka-dataset-master/account.asc"

account_schema = StructType(
    [
        StructField("account_id", IntegerType(), True),
        StructField("district_id", IntegerType(), True),
        StructField("frequency", StringType(), True),
        StructField("date", StringType(), True),
    ]
)

df = (
    spark.read.options(
        delimiter=";",
        header=True,
        encoding="UTF-8",
        mode="FAILFAST",
        enforceSchema=False,
    )
    .schema(account_schema)
    .csv(path)
)

# Calculate primary key and column-level null metrics.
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

account_metrics = profile_table(df, "account_id")

account_metrics.show()

spark.stop()
