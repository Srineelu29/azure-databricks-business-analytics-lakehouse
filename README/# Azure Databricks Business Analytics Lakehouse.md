\# Azure Databricks Business Analytics Lakehouse

\#\# Overview  
This project implements a production-style data engineering pipeline on Azure using Azure Data Lake Storage Gen2, Azure Databricks, Delta Lake, and Unity Catalog. The pipeline follows Medallion Architecture with Bronze, Silver, and Gold layers to ingest, clean, validate, and transform business transaction data into analytics-ready tables.

\#\# Architecture  
\- Source: Batch CSV business transaction dataset  
\- Storage: ADLS Gen2  
\- Compute: Azure Databricks  
\- Governance: Unity Catalog  
\- Format: Delta Lake  
\- Orchestration: Databricks Workflows  
\- Processing: Incremental ingestion and MERGE upserts

\#\# Data Flow  
Landing → Bronze → Silver → Gold

\#\# Layers  
\#\#\# Landing  
Raw CSV files uploaded into ADLS.

\#\#\# Bronze  
Raw ingested Delta tables with ingestion timestamp.

\#\#\# Silver  
Cleaned, typed, validated, and deduplicated data using MERGE on \`Order\_ID\`.

\#\#\# Gold  
Curated analytics tables:  
\- fact\_orders  
\- sales\_by\_region  
\- sales\_by\_category  
\- data\_quality\_report

\#\# Key Features  
\- Unity Catalog governance  
\- Managed Identity based ADLS access  
\- Incremental ingestion  
\- MERGE / upsert logic  
\- Data quality checks  
\- Workflow orchestration  
\- Delta Lake based storage

\#\# Incremental Load Example  
Initial load:  
\- Bronze: 10,000  
\- Silver: 10,000

Incremental file:  
\- 3 updated orders  
\- 2 new orders

After rerun:  
\- Bronze: 10,005  
\- Silver: 10,002

\#\# Repository Structure  
\`\`\`text  
architecture/  
notebooks/  
sql/  
docs/  
sample\_data/  
