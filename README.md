# End-to-End AWS Spotify Data Engineering Pipeline

This project demonstrates how to build an end-to-end data engineering pipeline on AWS Cloud using a Spotify dataset. Administrators first set up IAM users with precise permissions and create S3 staging and data warehouse buckets. Next, AWS Glue visual ETL jobs clean, join, and transform raw CSV files into compressed Parquet format. A Glue Crawler then automatically maps the transformed data schema to generate an accessible database catalog. Analysts subsequently use Amazon Athena to query the information with standard SQL commands. Finally, Amazon QuickSight connects to Athena to visualize the insights for business consumers.

**1. Project Overview & Architecture**

Modern cloud data platforms require robust, scalable, and automated pipelines capable of ingesting raw transactional datasets, performing distributed transformations, and surfacing clean analytical models for downstream business intelligence. This project documents an end-to-end cloud data engineering pipeline built on Amazon Web Services (AWS) using Apache Spark (PySpark), AWS Glue, Amazon S3, AWS Athena, and AWS QuickSight.

As established in the Date with Data engineering project architecture, the pipeline processes historical Spotify song and artist data through a tiered cloud data lake pattern. Raw CSV files are staged in an Amazon S3 staging layer, transformed and consolidated into an optimized columnar Parquet format using a distributed AWS Glue ETL job written in PySpark, catalogued automatically via an AWS Glue Crawler, queried interactively with serverless SQL via Amazon Athena, and visualized through executive dashboards in Amazon QuickSight:


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/1image.png)
