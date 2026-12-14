## Source Data Discovery

The source dataset contains 8 delimited text files with approximately 1,079,680 data records.

### Key Findings

- Transaction data represents approximately 97.84% of the total source record count.
- Multiple date and datetime representations require standardization.
- Customer birth numbers encode both date of birth and gender.
- Regional data requires explicit column name mapping.
- Missing values are represented inconsistently across source files.
- 16,666 transactions contain an undocumented transaction type (`VYBER`).
- All 183,114 transactions with an empty operation value are associated with interest credits.
- Customer-to-account relationships introduce a potential join fan-out risk.
- Missing counterparty information may be business-valid depending on the transaction type.

These findings will inform schema design, transformation rules, data quality checks and migration reconciliation.

### Physical Data Discovery

The source dataset was analyzed using native Linux utilities to establish file characteristics, data volume, structural consistency and integrity.

#### Source Data Inventory

| Source file | Records | Columns | Size (bytes) |
|---|---:|---:|---:|
| account.asc | 4,500 | 4 | 155,356 |
| card.asc | 892 | 4 | 31,588 |
| client.asc | 5,369 | 3 | 94,820 |
| disp.asc | 5,369 | 4 | 129,716 |
| district.asc | 77 | 16 | 6,574 |
| loan.asc | 682 | 7 | 27,037 |
| order.asc | 6,471 | 6 | 273,800 |
| trans.asc | 1,056,320 | 10 | 69,406,578 |
| **Total** | **1,079,680** | **54** | **70,125,469** |

Record counts are based on physical line counts, excluding headers.

#### File Characteristics

| Property | Value |
|---|---|
| File format | Delimited text (.asc) |
| Encoding | US-ASCII |
| Delimiter | Semicolon (;) |
| Quote character | Double quote |
| Line endings | CRLF |
| Header | Present |
| Decimal separator | Period (.) |

#### Structural Validation

All eight source files passed preliminary field count validation. No inconsistent field counts were detected using delimiter-based inspection.

Full parser-level validation will be performed during subsequent data profiling.

#### Data Integrity

SHA-256 checksums were generated for all source data files and stored in [berka_checksums.sha256](data/berka_checksums.sha256).

The checksum manifest establishes a reference for source data integrity and supports consistent input verification during SAS-to-Spark migration.

Original source files remain unchanged and are excluded from version control.