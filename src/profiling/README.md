### Metadata-driven Source Data Profiling

Implemented a reusable PySpark profiling component driven by a centralized source table registry.

The component supports:

- Explicit schema definitions for all eight source tables.
- Configurable source data loading.
- Primary key uniqueness and null validation.
- Dynamic column-level null profiling.
- Excess duplicate record detection.

All eight source tables were successfully profiled, covering 1,079,680 records. All candidate primary keys passed uniqueness and non-null validation.

Missing-value representations other than NULL require further data quality analysis.

### Relationship Cardinality and Join Fan-out Analysis

Source relationship analysis confirmed that:

- Each account has exactly one owner.
- 3,631 accounts have one disposition.
- 869 accounts have two dispositions.
- Each customer has exactly one disposition.

Joining transactions with all account dispositions resulted in significant data multiplication.

| Metric | Original | Unfiltered join | Owner-only join |
|---|---:|---:|---:|
| Record count | 1,056,320 | 1,262,625 | 1,056,320 |
| Total amount | 6,257,793,560.30 | 7,415,643,454.90 | 6,257,793,560.30 |

The unfiltered join inflated the transaction count by 19.53% and the total amount by 18.50%.

Filtering dispositions to account owners before joining preserved the original record count and total transaction amount.

This demonstrates the importance of relationship cardinality, data grain and business rules when migrating financial ETL processes.