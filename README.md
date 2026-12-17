# bakery-hygiene-analysis
Big Data Analysis of Bakery Food Hygiene Ratings Using Apache Spark SQL
Bakery Food Hygiene Analysis

Project Overview

This project analyses bakery food hygiene ratings across five UK cities: Birmingham, Manchester, Leeds, Liverpool and Bristol. The project uses Apache Spark SQL in Databricks to process, clean, integrate and analyse food hygiene data.

Dataset

The dataset was obtained from the UK Food Standards Agency.

Source: https://ratings.food.gov.uk/open-data

The original dataset contained 33,395 records, of which 415 bakery-related establishments were identified.

Technologies Used

- Databricks
- Apache Spark SQL
- XML
- Delta Lake
- Parquet

Project Implementation

- Data ingestion and preprocessing
- Data integration and SQL joins
- ELT pipeline and Parquet storage
- Data analysis and visualization
- Performance evaluation and Spark execution plan

How to Run

1. Download the five XML datasets.
2. Create the bakery_data volume in Databricks under workspace.default.
3. Upload the XML files into the bakery project folder within the volume.
4. Import the SQL notebook from this repository.
5. Connect to compute and run the cells in order.
6. Adjust the storage paths if necessary.

Author

Shannen Wambugu


