from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


# Account schema
account_schema = StructType([
    StructField("account_id", IntegerType(), True),
    StructField("district_id", IntegerType(), True),
    StructField("frequency", StringType(), True),
    StructField("date", StringType(), True),
])


# Card schema
card_schema = StructType([
    StructField("card_id", IntegerType(), True),
    StructField("disp_id", IntegerType(), True),
    StructField("type", StringType(), True),
    StructField("issued", StringType(), True),
])


# Client schema
client_schema = StructType([
    StructField("client_id", IntegerType(), True),
    StructField("birth_number", StringType(), True),
    StructField("district_id", IntegerType(), True),
])


# Disposition schema
disp_schema = StructType([
    StructField("disp_id", IntegerType(), True),
    StructField("client_id", IntegerType(), True),
    StructField("account_id", IntegerType(), True),
    StructField("type", StringType(), True),
])


# District schema
district_schema = StructType([
    StructField("A1", IntegerType(), True),
    StructField("A2", StringType(), True),
    StructField("A3", StringType(), True),
    StructField("A4", IntegerType(), True),
    StructField("A5", IntegerType(), True),
    StructField("A6", IntegerType(), True),
    StructField("A7", IntegerType(), True),
    StructField("A8", IntegerType(), True),
    StructField("A9", IntegerType(), True),
    StructField("A10", DecimalType(5, 2), True),
    StructField("A11", IntegerType(), True),
    StructField("A12", StringType(), True),
    StructField("A13", DecimalType(5, 2), True),
    StructField("A14", IntegerType(), True),
    StructField("A15", StringType(), True),
    StructField("A16", IntegerType(), True),
])


# Loan schema
loan_schema = StructType([
    StructField("loan_id", IntegerType(), True),
    StructField("account_id", IntegerType(), True),
    StructField("date", StringType(), True),
    StructField("amount", DecimalType(18, 2), True),
    StructField("duration", IntegerType(), True),
    StructField("payments", DecimalType(18, 2), True),
    StructField("status", StringType(), True),
])


# Standing order schema
order_schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("account_id", IntegerType(), True),
    StructField("bank_to", StringType(), True),
    StructField("account_to", StringType(), True),
    StructField("amount", DecimalType(18, 2), True),
    StructField("k_symbol", StringType(), True),
])


# Transaction schema
trans_schema = StructType([
    StructField("trans_id", IntegerType(), True),
    StructField("account_id", IntegerType(), True),
    StructField("date", StringType(), True),
    StructField("type", StringType(), True),
    StructField("operation", StringType(), True),
    StructField("amount", DecimalType(18, 2), True),
    StructField("balance", DecimalType(18, 2), True),
    StructField("k_symbol", StringType(), True),
    StructField("bank", StringType(), True),
    StructField("account", StringType(), True),
])


# Metadata dictionary
source_tables = {
    "account": {
        "file_name": "account.asc",
        "primary_key": "account_id",
        "schema": account_schema,
    },
    "card": {
        "file_name": "card.asc",
        "primary_key": "card_id",
        "schema": card_schema,
    },
    "client": {
        "file_name": "client.asc",
        "primary_key": "client_id",
        "schema": client_schema,
    },
    "disp": {
        "file_name": "disp.asc",
        "primary_key": "disp_id",
        "schema": disp_schema,
    },
    "district": {
        "file_name": "district.asc",
        "primary_key": "A1",
        "schema": district_schema,
    },
    "loan": {
        "file_name": "loan.asc",
        "primary_key": "loan_id",
        "schema": loan_schema,
    },
    "order": {
        "file_name": "order.asc",
        "primary_key": "order_id",
        "schema": order_schema,
    },
    "trans": {
        "file_name": "trans.asc",
        "primary_key": "trans_id",
        "schema": trans_schema,
    },
}


# Source foreign key relationships
source_relationships = [
    {
        "child_table": "account",
        "foreign_key": "district_id",
        "parent_table": "district",
        "primary_key": "A1",
    },
    {
        "child_table": "client",
        "foreign_key": "district_id",
        "parent_table": "district",
        "primary_key": "A1",
    },
    {
        "child_table": "disp",
        "foreign_key": "client_id",
        "parent_table": "client",
        "primary_key": "client_id",
    },
    {
        "child_table": "disp",
        "foreign_key": "account_id",
        "parent_table": "account",
        "primary_key": "account_id",
    },
    {
        "child_table": "card",
        "foreign_key": "disp_id",
        "parent_table": "disp",
        "primary_key": "disp_id",
    },
    {
        "child_table": "loan",
        "foreign_key": "account_id",
        "parent_table": "account",
        "primary_key": "account_id",
    },
    {
        "child_table": "order",
        "foreign_key": "account_id",
        "parent_table": "account",
        "primary_key": "account_id",
    },
    {
        "child_table": "trans",
        "foreign_key": "account_id",
        "parent_table": "account",
        "primary_key": "account_id",
    },
]