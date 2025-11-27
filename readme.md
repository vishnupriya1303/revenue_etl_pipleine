# PySpark ETL Pipeline – Orders & Products Revenue Analysis

This project is an end-to-end **ETL pipeline built using PySpark**, where data is
ingested from GitHub CSV files, cleaned, transformed, joined, and finally aggregated
to compute **total revenue by product category**.

## 🚀 Project Overview

### ✔ Extraction
- Read `orders.csv` and `products.csv` from GitHub (public raw URLs)
- Loaded data into Spark DataFrames

### ✔ Data Cleaning
- Filled missing order quantities
- Converted data types
- Replaced missing categories with `"unknown"`

### ✔ Transformation
- Joined orders and products on `product_id`
- Calculated revenue = `quantity * price`
- Aggregated revenue by category

### ✔ Output
Sorted results showing **top revenue-generating categories**.

---

## 🧠 Tech Stack
- **PySpark**
- **Python (pandas)**
- **Spark SQL Functions**
- **GitHub Raw Data Sources**

---

## 📂 Files Included
- `etl_pipeline.py` → Main PySpark ETL script  
- `README.md` → Project documentation


