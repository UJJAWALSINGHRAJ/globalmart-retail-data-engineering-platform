\# GlobalMart Retail Data Engineering Platform



\## Project Overview



GlobalMart Retail Data Engineering Platform is an end-to-end cloud-based Data Engineering project designed to process, transform, and analyze retail business data from multiple sources. The project integrates POS (Point of Sale), ERP, Inventory, and IoT datasets into a centralized Snowflake Data Warehouse for reporting, analytics, and business intelligence.



This project demonstrates real-world Data Engineering concepts including ETL/ELT pipelines, Change Data Capture (CDC), Data Warehousing, Materialized Views, Streams, and Cloud Data Integration using AWS S3 and Snowflake.



---



\## Business Problem



Retail organizations generate large volumes of data from different systems such as:



\* POS Transactions

\* ERP Orders

\* Inventory Management Systems

\* IoT Devices and Sensors



These datasets are often isolated and difficult to analyze together.



The objective of this project is to build a scalable cloud-based platform that consolidates all business data into a single analytics-ready environment for decision making.



---



\## Architecture



AWS S3 → Snowflake Raw Layer → Staging Layer → CDC \& Streams → Data Mart Layer → Business Reports



\### Data Sources



1\. POS Transaction Data (CSV)

2\. ERP Orders \& Inventory Data (Parquet)

3\. IoT Sensor \& Alert Data (JSON)



---



\## Technologies Used



\* Snowflake

\* AWS S3

\* SQL

\* ETL / ELT Pipelines

\* Snowflake Streams

\* MERGE Operations

\* Materialized Views

\* Change Data Capture (CDC)

\* Data Warehousing

\* Data Modeling



---



\## Key Features



\### Data Ingestion



\* Loaded CSV, Parquet, and JSON datasets from AWS S3.

\* Created external stages and file formats for automated loading.



\### Data Transformation



\* Standardized and cleaned raw data.

\* Built Silver Layer tables for analytics-ready datasets.



\### Change Data Capture (CDC)



\* Implemented Snowflake Streams.

\* Captured incremental changes from source systems.



\### IoT Processing



\* Parsed nested JSON data.

\* Extracted sensor readings and alerts using LATERAL FLATTEN.



\### Data Warehouse Layer



\* Created fact tables for daily sales reporting.

\* Built materialized views for performance optimization.



\### Business Analytics



Generated insights such as:



\* Store Revenue Analysis

\* Category-wise Sales Performance

\* ERP Cost Tracking

\* Inventory Monitoring

\* IoT Alert Analysis



---



\## Project Outcomes



\* Built scalable cloud-native data pipelines.

\* Reduced manual reporting effort through automated transformations.

\* Enabled centralized business reporting and analytics.

\* Demonstrated enterprise-level Data Engineering practices.



---



\## Skills Demonstrated



\* Data Engineering

\* ETL / ELT Development

\* Snowflake

\* AWS S3

\* SQL Development

\* CDC Implementation

\* Data Warehousing

\* Data Modeling

\* Business Intelligence



---



\## Author



\*\*Ujjawal Kumar\*\*



B.Tech – Computer Science \& Engineering

Data Engineering Enthusiast



