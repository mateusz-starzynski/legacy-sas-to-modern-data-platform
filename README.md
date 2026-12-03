# Legacy SAS to Modern Data Platform Migration

## Project Overview

A Data Engineering project simulating the migration of legacy SAS banking ETL processes to a modern Lakehouse platform using Python, PySpark, Spark SQL, Databricks and Delta Lake.

The project focuses on preserving existing business logic and data consistency while improving scalability, maintainability and operational reliability.

## Project Objectives

- Analyze and reverse-engineer legacy SAS ETL processes.
- Migrate business logic to PySpark and Spark SQL.
- Validate functional equivalence through data reconciliation.
- Implement Medallion Architecture (Bronze, Silver, Gold).
- Design incremental and idempotent data pipelines.
- Implement data quality, monitoring and recovery mechanisms.
- Evaluate performance and scalability using synthetic datasets.
- Implement orchestration, automated testing and CI/CD.

## Planned Technology Stack

**Core technologies:**
- SAS 9.4
- Python
- Apache Spark / PySpark
- Spark SQL
- Databricks
- Delta Lake
- Parquet
- Git

**Supporting technologies:**
- PostgreSQL
- Unity Catalog
- Lakeflow Jobs
- pytest
- GitHub Actions

## Data Sources

The proposed primary data source is the Berka Financial Dataset. Additional synthetic datasets will be generated based on source data characteristics to support scalability and reliability testing.

## Project Status

Work in progress. Documentation, architectural decisions and implementation details will be updated throughout the project lifecycle.

## Disclaimer

This is an independent portfolio project inspired by legacy data platform modernization initiatives in the banking industry. It is not affiliated with any financial institution.
