# Bank Fraud Alert Pipeline

## Architecture
Daily CSV -> Landing Volume (S3 in production) -> Auto Loader -> Bronze -> Silver -> Gold
Storage: Delta Lake. Code: GitHub. Deployment: Jenkins.

## Tables
| Layer | Table | Description |
|---|---|---|
| Bronze | bronze_transactions | Raw data with audit columns |
| Silver | silver_transactions | Deduplicated, null customer removed, typed |
| Gold | gold_high_value | Transactions above 50,000 |
| Gold | gold_suspicious | Customers with more than 5 transactions per day |

## Rollback
View history: DESCRIBE HISTORY workspace.default.silver_transactions
Restore: RESTORE TABLE workspace.default.silver_transactions TO VERSION AS OF <n>

## Access required
- Read access to landing location
- Write access to target schema
- Databricks token (stored as a Jenkins credential)
