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

### Berka Financial Dataset

The primary data source is the Berka Financial Dataset (PKDD'99 Financial Dataset), containing anonymized historical data from a Czech bank.

- **Source:** [Berka Dataset Repository](https://github.com/jlacko/berka-dataset)
- **Original format:** ASC (delimited text files)
- **Volume:** Approximately 1.09 million records
- **Number of source tables:** 8

| Table | Description |
|---|---|
| `account` | Bank accounts |
| `client` | Bank customers |
| `disp` | Relationships between customers and accounts |
| `trans` | Financial transactions |
| `loan` | Loans and loan status |
| `order` | Standing payment orders |
| `card` | Payment cards |
| `district` | Regional and demographic information |

### Dataset Selection Rationale

The Berka Financial Dataset was selected due to its:

- Real-world banking context.
- Relational data model with multiple interconnected entities.
- Historical transaction data suitable for batch and incremental processing scenarios.
- Legacy file formats suitable for ingestion and transformation.
- Potential for implementing complex banking business rules.
- Suitability for SAS-to-Spark migration and reconciliation testing.

### Synthetic Data Generation

The original dataset provides a realistic foundation but has a limited volume for large-scale distributed processing tests.

A custom synthetic data generator will be developed based on the characteristics and statistical distributions identified during source data profiling.

The generated datasets will support:

- Configurable data volumes.
- Referential integrity.
- Incremental data delivery.
- Controlled data quality issues.
- Performance and scalability testing.
- Pipeline reliability and recovery scenarios.

## Project Status

Work in progress. Documentation, architectural decisions and implementation details will be updated throughout the project lifecycle.

## Disclaimer

This is an independent portfolio project inspired by legacy data platform modernization initiatives in the banking industry. It is not affiliated with any financial institution.
