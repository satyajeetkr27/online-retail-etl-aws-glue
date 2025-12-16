# Online Retail ETL Pipeline (AWS Glue + PySpark + Athena)

## 📌 Problem Statement
Online retail systems generate large volumes of transactional CSV data stored in Amazon S3.  
This raw data often contains schema inconsistencies, missing or invalid values, duplicate records, and non-standard date formats, making it unsuitable for analytics and reporting.

The objective of this project is to design and implement a **scalable, analytics-ready ETL pipeline** on AWS that cleans, transforms, and optimizes retail data for efficient querying.

---

## 🏗 Architecture
S3 (CSV)  
→ AWS Glue Crawler  
→ AWS Glue Data Catalog  
→ AWS Glue Job (PySpark Transformations)  
→ S3 (Parquet, Partitioned)  
→ Amazon Athena (Analytics)

![Architecture](docs/architecture.png)

---

## ⚙️ Tech Stack
- Python  
- PySpark  
- AWS Glue (Job, Crawler, Data Catalog)  
- Amazon S3  
- Amazon Athena  
- Parquet  

---

## 📂 Data Description
- **Domain:** Online Retail  
- **Source Format:** CSV  
- **Target Format:** Parquet  
- **Partition Columns:** `year`, `month`  
- **Tables:** Single fact table  

---

## 🔄 ETL Flow

### Extract
- Raw CSV data is stored in Amazon S3
- AWS Glue Crawler scans the data and creates a table in the Glue Data Catalog
- Glue job reads data directly from the catalog using PySpark

### Transform
- Schema cleaning and standardization
- Handling missing and invalid values
- Date normalization to a consistent format
- Deduplication using window functions to retain the latest record per key
- Added derived columns such as `year` and `month` for partitioning
- Implemented logging to track job execution and transformation steps

### Load
- Transformed data is written back to Amazon S3 in **Parquet format**
- Data is partitioned by `year` and `month`
- Used `coalesce()` to optimize the number of output files and reduce small file issues

---

## 🔍 Analytics with Amazon Athena
- The transformed Parquet data stored in S3 is queried using **Amazon Athena**
- Partitioned data enables faster query performance and reduced scan costs
- Athena allows ad-hoc SQL analysis on cleaned online retail data without provisioning infrastructure

---

## 📊 Key Transformation Example
```pyspark
w = Window.partitionBy("invoice_no", "stock_code").orderBy(col("invoice_ts").desc())
df = df.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")
