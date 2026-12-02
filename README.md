# End-to-End AWS Spotify Data Engineering Pipeline

This project demonstrates how to build an end-to-end data engineering pipeline on AWS Cloud using a Spotify dataset. Administrators first set up IAM users with precise permissions and create S3 staging and data warehouse buckets. Next, AWS Glue visual ETL jobs clean, join, and transform raw CSV files into compressed Parquet format. A Glue Crawler then automatically maps the transformed data schema to generate an accessible database catalog. Analysts subsequently use Amazon Athena to query the information with standard SQL commands. Finally, Amazon QuickSight connects to Athena to visualize the insights for business consumers.

**1. Project Overview & Architecture**

Modern cloud data platforms require robust, scalable, and automated pipelines capable of ingesting raw transactional datasets, performing distributed transformations, and surfacing clean analytical models for downstream business intelligence. This project documents an end-to-end cloud data engineering pipeline built on Amazon Web Services (AWS) using Apache Spark (PySpark), AWS Glue, Amazon S3, AWS Athena, and AWS QuickSight.

As established in the Date with Data engineering project architecture, the pipeline processes historical Spotify song and artist data through a tiered cloud data lake pattern. Raw CSV files are staged in an Amazon S3 staging layer, transformed and consolidated into an optimized columnar Parquet format using a distributed AWS Glue ETL job written in PySpark, catalogued automatically via an AWS Glue Crawler, queried interactively with serverless SQL via Amazon Athena, and visualized through executive dashboards in Amazon QuickSight:


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/1image.png)

The architecture connects five core cloud processing phases:


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/2image.png)


## Key Technologies & AWS Services

-	Amazon Simple Storage Service (S3): Serves as the primary data lake storage, structured into staging, data warehouse, and query result layers.
-	AWS Identity and Access Management (IAM): Provides fine-grained access control, least-privilege user access, and service execution roles.
-	AWS Glue 4.0 (PySpark Engine): Orchestrates serverless distributed Data Extract, Transform, Load (ETL) processing using PySpark on managed Apache Spark clusters.
-	AWS Glue Data Catalog & Crawlers: Automatically inspects S3 data partitions, infers schemas, and maintains unified database catalog tables.
-	Amazon Athena: Runs serverless, interactive SQL queries directly against Parquet datasets in S3 without infrastructure provisioning.
-	Amazon QuickSight: Connects directly to Athena query layers to deliver enterprise business intelligence and data visualization dashboards.

2. Dataset Architecture & Pre-processing
The underlying data foundation originates from the Spotify 2023 dataset. The original raw dataset comprises five separate CSV files detailing albums, artists, track metrics, track popularity, and audio feature attributes such as danceability, energy, loudness, mode, speechiness, liveness, and valence.

**Here’s the link to the raw datasets.csv** --> https://drive.google.com/file/d/13FJEwv__s2tCEdJQOwgm5q2JSS1MDlox/view?usp=sharing

To optimize pipeline execution and maintain clean relational boundaries, the raw sources undergo initial pre-processing to consolidate overlapping dimensions into three clean relational files before ingestion into the cloud staging layer:

1.	albums.csv: Contains details regarding album identifiers, album names, artist links, total tracks, and release dates.
2.	artists.csv: Captures artist metadata including unique artist identifiers, artist names, total follower counts, and music genres.
3.	tracks.csv: Stores track-level metric details including unique track identifiers, track names, and popularity scores.

**Here’s the link to the 3 x processed datasets.csv** --> https://drive.google.com/file/d/1_MJGkDuBYUWVVjS5s4DIDfTjO8yIbFsr/view?usp=sharing


Data Model & Attribute Mapping

Before ingestion into the staging layer, the relational attributes across the three primary entity files establish explicit key relationships used during Spark joining operations.


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/3image.png)


3. Security & IAM Access Control
Following cloud data architecture best practices, administrative activities are segregated from daily data pipeline tasks. As demonstrated in the setup tutorial, direct execution under the AWS Root account is strictly avoided to mitigate security risks.

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/4image.png)


a)	Let’s start by creating an AWS account @ https://aws.amazon.com/
b)	Once the account is created, you will see the following screen, click on the bottom centre: “Done: go to the AWS Management Console”

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/5image.png)

c)	Open the AI assistant within AWS and ask the steps to create an IAM user. Follow the steps:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/6image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/7image.png)

1. Dedicated IAM User Configuration

A dedicated IAM user named is created for daily operations with console login privileges and assigned explicit permissions covering required AWS services:

•	AmazonS3FullAccess: Enables creating buckets and managing object ingestion.
•	AWSGlueConsoleFullAccess: Grants full management access to Glue Visual ETL jobs and Crawlers.
•	AmazonAthenaFullAccess: Allows running SQL queries and managing query workgroups.
•	AmazonQuickSightAthenaAccess: Authorizes QuickSight to read Athena data catalogs.


To validate least-privilege security enforcement during setup, navigating to unauthorized services (such as AWS CloudWatch) produces an explicit Access Denied error, confirming that administrative root boundaries remain protected.

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/8image.png)

Create user:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/9image.png)

Now let’s create an S3 Bucket (Data Lake Setup):

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/10image.png)

Go to AWS Services  Storage  S3  Create Bucket

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/11image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/12image.png)

Give your bucket a name:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/13image.png)

Press “Create”:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/14image.png)

Click on CREATE FOLDER. We will be creating two folders within our bucket:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/15image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/16image.png)

Now let’s choose the Staging folder and upload our processed CSV files:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/17image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/18image.png)

Now our data has been successfully uploaded to the Staging folder:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/19image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/20image.png)

2. Service Execution Role for AWS Glue

AWS Glue requires an assumed service role to interact with S3 storage objects during Spark job execution. An IAM role named glue_access_s3 is configured under the IAM Role management console:

•	Trusted Entity: AWS Service (glue.amazonaws.com).
•	Attached Permission Policy: AmazonS3FullAccess.

This service role grants the serverless Glue Spark nodes the necessary authorization to read raw data from the staging bucket and write Parquet partitions into the target data warehouse destination bucket.

4. Storage Layer Setup (Amazon S3)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/21image.png)

5. ETL Pipeline & PySpark Script (AWS Glue 4.0)
6. 
The core data processing pipeline is built using AWS Glue 4.0 Visual ETL, which automatically compiles visual node logic into executable PySpark code running on managed Apache Spark.
Pipeline Logic & Node Mapping

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/22image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/23image.png)


AWS Glue Job Cluster Provisioning

AWS Glue offers two main worker node types for Spark execution: g1x (4 vCPUs, 16 GB RAM, 64 GB disk) and g2x (8 vCPUs, 32 GB RAM, 128 GB disk). For this project workload, 5 g1x workers provide optimal concurrency and cost efficiency.

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/24image.png)

Open the AWS Glue service:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/25image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/26image.png)

Click 3 x times on the Amazon S3 source (we have 3 x CSV files as source data):

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/27image.png)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/28image.png)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/29image.png)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/30image.png)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/31image.png)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/32image.png)


Do the same process for Albums and Tracks. You should get the following now:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/33image.png)

Now use the ADD NODES button  TRANSFORMS  JOIN. Connect Artist + Albums + Track id

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/34image.png)

Add a condition:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/35image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/36image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/37image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/38image.png)

Now let’s drop all unnecessary columns. Go to the ADD NODES button  TRANSFORMS  DROP FIELDS

[.Track_id](drop) = [id](drop) = [track_id](keep)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/39image.png)

Now let’s select our target: Amazon S3:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/40image.png)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/41image.png)

Destination: datawarehouse

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/42image.png)

Now our Pipeline is ready, let’s give it a name:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/43image.png)


![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/44image.png)

Execution Monitoring & Verification

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/45image.png)

At this point now, we would need to assign an IAM role [Go to root user account  IAM  Rules  Create Role  AWS Service  Service = Glue  Next  AmazonS3FullAccess  Next  Role Name  Create Role] that allows AWS Glue to access S3 Bucket. 

Let’s set the job details and SAVE and RUN:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/46image.png)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/47image.png)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/48image.png)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/49image.png)

Now our job has ran successfully! 

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/50image.png)

Upon running the Glue job, execution monitoring confirms successful pipeline completion. In S3, inspect the target folder s3://project-date-with-data/data warehouse/. The job successfully generates 16 Snappy-compressed Parquet partition files (evenly distributed at approximately 3.3 MB per block), verifying balanced execution across Spark cluster nodes.

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/51image.png)

6. Data Cataloguing & Metadata Crawling

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/52image.png)

To enable serverless SQL queries on top of raw Parquet files stored in S3, an AWS Glue Crawler is implemented to construct metadata definitions inside the AWS Glue Data Catalog.

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/53image.png)

Go to AWS GLUE  DATA CATALOG  CRAWLERS  CREATE CRAWLER  SET CRAWLER PROPERTIES  NEXT  ADD A DATA SOURCE  ADD AN S3 DATA SOURCE 

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/54image.png)

 NEXT  GIVE IT A NAME  CREATE A DATABASE

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/55image.png)


Review the settings and click CREATE CRAWLER:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/56image.png)


Now RUN the crawler and allow a few seconds for it to complete:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/57image.png)

We have a new Table:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/58image.png)

7. Serverless SQL Analytics (AWS Athena)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/59image.png)

Amazon Athena provides an interactive, serverless SQL engine capable of querying Parquet tables stored in S3 directly through the AWS Glue Data Catalog.
Athena Setup & Configuration:

1.	Query Result Storage: Athena requires a designated S3 bucket to output query results. The bucket s3://athena-output-spotify-project/ is created and assigned under Athena Workgroup Settings.
2.	Database Context: Connects to the Spotify Glue Data Catalog database.
3.	Table Binding: Binds directly to the catalogued data_warehouse table.
Sample Analytical SQL Queries
Once connected, data engineers and analysts can run ad-hoc ANSI SQL queries directly against the data warehouse layer:
In Athena, go to LAUNCH QUERY EDITOR

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/60image.png)

Before we start the queries, go to AMAZON S3  CREATE BUCKET  GIVE IT A NAME  CREATE BUCKET:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/61image.png)

Now go back to the query editor   MANAGE SETTINGS  BROWSE S3  CHOOSE YOUR QUERY OUTPUT BUCKET WE JUST CREATED  SAVE:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/62image.png)

Run your first query:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/63image.png)

Get your first results:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/64image.png)

Run your second query:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/65image.png)

Get your second results:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/66image.png)

Run your third query:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/68image.png)

Get your third results:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/69image.png)

Last query:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/70image.png)

Last results:

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/71image.png)

Execution results are written to s3://athena-output-spotify-project/, demonstrating sub-second query execution made possible by Parquet's columnar file layout and predicate pushdown.

8. Business Intelligence & Dashboards (AWS QuickSight)

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/67image.png)

AWS QuickSight provides serverless business intelligence visual analytics connected directly to the Athena query layer. This is a paid service so I am going to stop here! 

10. Key Engineering Takeaways & Repository Setup
11. 
This AWS Spotify data engineering project demonstrates core cloud data platform design patterns used across enterprise data engineering teams:

•	Storage Cost Optimization: Transforming raw CSV inputs into Snappy-compressed Parquet reduced storage footprint significantly while boosting query speed.
•	Serverless Analytics: Leveraging AWS Glue, Athena, and QuickSight eliminates server provisioning and infrastructure management overhead.
•	Data Catalog Standardization: Using AWS Glue Crawlers automates schema discovery and keeps metadata synchronized with underlying S3 data changes.

By publishing this structured implementation guide and codebase to GitHub, data engineers can demonstrate hands-on expertise with cloud storage topology, PySpark ETL development, IAM access governance, serverless querying, and end-to-end cloud data pipeline orchestration.

![Mona]( https://github.com/aleriudoms-11/AWS-PySpark-End-To-End-Data-Engineering-Project/blob/main/Images/72image.png)


Thank you!

