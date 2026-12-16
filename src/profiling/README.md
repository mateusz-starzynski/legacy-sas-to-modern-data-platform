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