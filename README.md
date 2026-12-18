# Retail / E-commerce Sales Lakehouse

End-to-end Azure Data Engineering project using Azure Data Factory, Azure SQL Database, ADLS Gen2, Azure Databricks, Unity Catalog, Azure Key Vault and 【entity-github¦canonical_name=github】 PR workflow.

## Architecture
Azure SQL retail-store-a (Mumbai) and retail-store-b (Pune) -> ADF Bronze ingestion -> ADLS Gen2 Parquet partitioned by source and ingestion_date -> Databricks PySpark Silver delta tables -> Databricks Gold star schema -> Power BI-ready Gold layer

## Source Tables
customers, products, stores, orders, order_items, payments

## Bronze
- PL_Retail_Bronze_Ingestion loops both store databases
- PL_Retail_Bronze_Source_Ingestion loops 6 tables per store
- Parametrized datasets for DatabaseName, SchemaName, TableName, SourceSystem and IngestionDate
- Adds source_system and ingestion_date columns
- Path: bronze/{table}/source={source_system}/ingestion_date={date}/data.parquet

## Silver
- Notebook: 01_Silver_Retail
- Reads Bronze Parquet through Unity Catalog External Location
- Trims string columns, removes duplicates, standardizes schema
- Writes delta tables to retaildatabricks_ck26.silver
- Counts: customers 10, products 10, stores 2, orders 10, order_items 14, payments 10

## Gold
- Notebook: 02_Gold_Retail
- Writes delta tables to retaildatabricks_ck26.gold
- dim_customer, dim_product, dim_store, dim_date, fact_orders, fact_payments

## Orchestration
PL_Retail_Master -> Execute_Bronze -> Execute_Silver (JOB_Silver_Retail) -> Execute_Gold (JOB_Gold_Retail)

## Security
- Secrets stored in Azure Key Vault kv-retail-ck26
- ADF linked services use Key Vault secret references and Managed Identity
- Databricks ADLS access uses Access Connector, Storage Credential and External Location
- No passwords or keys committed to Git

## CI/CD Workflow
feature branch -> Pull Request -> review -> squash merge to main -> Publish from main in ADF
- feature/retail-setup: linked services and Key Vault integration
- feature/retail-bronze: Bronze ingestion pipelines and datasets
- feature/retail-silver-gold: Silver, Gold and Master pipelines
