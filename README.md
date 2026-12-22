# Financial Transaction Data Analysis with PySpark

![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=flat&logo=apachespark&logoColor=white)
![Status](https://img.shields.io/badge/Status-Completed-success)

## Project Overview

This project evaluates the scalability and processing performance
of PySpark using over 5 million financial transactions from the
IBM AML HI-Small dataset.

The project focuses on data quality management, data validation,
large-scale data processing and performance optimization.

## Project Objectives

- Clean and standardize large-scale financial transaction data.
- Evaluate data accuracy, completeness and consistency.
- Identify duplicate records and invalid values.
- Analyze the impact of partitioning and caching.
- Evaluate processing performance across different data sizes.

## Dataset

| Attribute | Details |
|---|---|
| Dataset | IBM AML HI-Small |
| Total Transactions | 5,078,345 |
| Data Type | Synthetic Financial Transactions |
| Data Scales | 25%, 50%, 100% |
| Columns after Transformation | 15 |

## Technologies

- Python
- Apache Spark
- PySpark
- Spark DataFrame API

## Data Processing Pipeline

1. Data ingestion
2. Schema validation
3. Data cleaning and standardization
4. Missing value handling
5. Duplicate detection
6. Feature engineering
7. Data aggregation
8. Performance benchmarking
9. Result validation

## Key Results

| Performance Indicator | Result |
|---|---:|
| Transactions Processed | 5,078,345 |
| Benchmark Runs | 72 |
| Validation Checks Passed | 216/216 |
| Validation Pass Rate | 100% |
| Duplicate Records Identified | 9 |
| Data Retention Rate | 100% |
| Invalid Engineered Features | 0 |

## Key Findings

- Processing time did not increase proportionally with
  dataset size across all configurations.
- Partitioning and caching strategies affected processing
  performance.
- All tested configurations produced consistent aggregation
  results.
- Duplicate records were retained because the dataset lacked
  unique transaction identifiers.

## Skills Demonstrated

- Big Data Processing
- Data Cleaning and Transformation
- Data Quality Management
- Data Validation
- Feature Engineering
- Performance Benchmarking
- Analytical Thinking
- Business Data Analysis

## Business Applications

The data processing and validation methods demonstrated in
this project can be adapted to financial reporting, customer
data management, transaction monitoring and data-driven
business operations.

## Academic Background

**Course:** Big Data Analytics in Finance

**Institution:** University of Economics and Law, VNU-HCM

**Completed:** November 2026

## Author

**Le Thi Hang Anh**

Financial Technology Student

University of Economics and Law, VNU-HCM

[GitHub Profile](https://github.com/hanganhle)
