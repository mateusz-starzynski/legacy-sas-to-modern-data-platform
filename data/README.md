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

The original source files remain unchanged. Identified transformation rules will be validated before implementation.