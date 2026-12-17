-- Databricks notebook source
-- MAGIC %md
-- MAGIC environment setup
-- MAGIC

-- COMMAND ----------

SHOW CATALOGS;

-- COMMAND ----------

SHOW SCHEMAS IN workspace;


-- COMMAND ----------

SHOW VOLUMES IN workspace.default;

-- COMMAND ----------

LIST '/Volumes/workspace/default/bakery_data/bakery project/';

-- COMMAND ----------

SELECT *
FROM read_files(
    '/Volumes/workspace/default/bakery_data/bakery project/*.xml',
    format => 'xml',
    rowTag => 'EstablishmentDetail'
)
LIMIT 10;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.default.food_businesses_raw
USING DELTA
AS
SELECT *,
       _metadata.file_name AS source_file
FROM read_files(
    '/Volumes/workspace/default/bakery_data/bakery project/*.xml',
    format => 'xml',
    rowTag => 'EstablishmentDetail'
);

-- COMMAND ----------

SELECT *
FROM workspace.default.food_businesses_raw
LIMIT 20;

-- COMMAND ----------

SELECT COUNT(*) AS total_records
FROM workspace.default.food_businesses_raw;

-- COMMAND ----------

SELECT source_file,
       COUNT(*) AS total_records
FROM workspace.default.food_businesses_raw
GROUP BY source_file
ORDER BY total_records DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Data preprocessing
-- MAGIC

-- COMMAND ----------

DESCRIBE workspace.default.food_businesses_raw;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.1 Missing Values Identification
-- MAGIC
-- MAGIC The dataset is examined for missing values in key
-- MAGIC attributes before data cleaning and transformation.

-- COMMAND ----------

   SELECT
    COUNT(*) AS total_records,
    COUNT_IF(FHRSID IS NULL) AS missing_ids,
    COUNT_IF(BusinessName IS NULL) AS missing_names,
    COUNT_IF(BusinessType IS NULL) AS missing_types,
    COUNT_IF(RatingValue IS NULL) AS missing_ratings,
    COUNT_IF(RatingDate IS NULL) AS missing_dates,
    COUNT_IF(PostCode IS NULL) AS missing_postcodes,
    COUNT_IF(LocalAuthorityName IS NULL) AS missing_locations,
    COUNT_IF(Geocode IS NULL) AS missing_geocode,
    COUNT_IF(Scores IS NULL) AS missing_scores
FROM workspace.default.food_businesses_raw;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.2 Duplicate Records Identification
-- MAGIC
-- MAGIC The dataset is examined for repeated establishment
-- MAGIC identifiers to identify potential duplicate records.

-- COMMAND ----------

SELECT
    FHRSID,
    COUNT(*) AS occurrence_count
FROM workspace.default.food_businesses_raw
GROUP BY FHRSID
HAVING COUNT(*) > 1
ORDER BY occurrence_count DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.3 Rating Value Examination
-- MAGIC
-- MAGIC Hygiene rating values are examined to identify
-- MAGIC non-numerical entries before data transformation.

-- COMMAND ----------

SELECT
    RatingValue,
    COUNT(*) AS total_businesses
FROM workspace.default.food_businesses_raw
GROUP BY RatingValue
ORDER BY total_businesses DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.4 Data Cleaning and Transformation
-- MAGIC
-- MAGIC A cleaned table is created by selecting relevant
-- MAGIC attributes, standardising text values and converting
-- MAGIC hygiene ratings into numerical values for analysis.

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.default.food_businesses_cleaned
USING DELTA AS
SELECT
    FHRSID,
    TRIM(BusinessName) AS BusinessName,
    TRIM(BusinessType) AS BusinessType,
    TRIM(PostCode) AS PostCode,
    TRIM(LocalAuthorityName) AS LocalAuthorityName,
    RatingValue AS RatingStatus,
    TRY_CAST(RatingValue AS INT) AS HygieneRating,
    TRY_CAST(RatingDate AS DATE) AS RatingDate,
    source_file
FROM workspace.default.food_businesses_raw;

-- COMMAND ----------

SELECT *
FROM workspace.default.food_businesses_cleaned
LIMIT 20;

-- COMMAND ----------

SELECT
    FHRSID,
    BusinessName,
    RatingValue,
    RatingDate AS OriginalRatingDate,
    TRY_CAST(RatingDate AS DATE) AS ConvertedRatingDate
FROM workspace.default.food_businesses_raw
WHERE TRY_CAST(RatingDate AS DATE) IS NULL
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.5 Cleaned Dataset Validation
-- MAGIC
-- MAGIC The cleaned dataset is validated to confirm record
-- MAGIC preservation and successful data type conversion.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(HygieneRating) AS numerical_ratings,
    COUNT_IF(HygieneRating IS NULL) AS missing_ratings,
    COUNT_IF(RatingDate IS NULL) AS missing_dates,
    COUNT_IF(PostCode IS NULL) AS missing_postcodes,
    COUNT_IF(HygieneRating NOT BETWEEN 0 AND 5)
        AS invalid_ratings,
    COUNT(DISTINCT FHRSID) AS unique_businesses
FROM workspace.default.food_businesses_cleaned;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Data Integration and Transformation

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 4.1 Business Category Examination
-- MAGIC
-- MAGIC Business categories are examined to determine
-- MAGIC how bakery-related establishments can be identified.

-- COMMAND ----------

SELECT
    BusinessType,
    COUNT(*) AS total_businesses
FROM workspace.default.food_businesses_cleaned
GROUP BY BusinessType
ORDER BY total_businesses DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 4.2 Bakery Identification
-- MAGIC
-- MAGIC Bakery-related establishments are identified using
-- MAGIC keywords in their business names.

-- COMMAND ----------

SELECT
    FHRSID,
    BusinessName,
    BusinessType,
    LocalAuthorityName,
    HygieneRating
FROM workspace.default.food_businesses_cleaned
WHERE LOWER(BusinessName) RLIKE
    'bakery|bakeries|bakers|bakehouse|patisserie|pâtisserie'
ORDER BY BusinessName;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 4.3 Bakery Dataset Creation
-- MAGIC
-- MAGIC Bakery-related establishments are extracted from
-- MAGIC the cleaned dataset and stored in a separate
-- MAGIC Delta table for further analysis.

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.default.bakery_cleaned
USING DELTA AS
SELECT *
FROM workspace.default.food_businesses_cleaned
WHERE LOWER(BusinessName) RLIKE
    'bakery|bakeries|bakers|bakehouse|patisserie|pâtisserie';

-- COMMAND ----------

SELECT *
FROM workspace.default.bakery_cleaned
LIMIT 20;

-- COMMAND ----------

SELECT COUNT(*) AS total_bakeries
FROM workspace.default.bakery_cleaned;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. ETL/ELT Pipeline
-- MAGIC
-- MAGIC ### 5.1 Processed Data Storage
-- MAGIC
-- MAGIC The processed bakery dataset is exported in
-- MAGIC Parquet format for efficient storage and analysis.

-- COMMAND ----------

INSERT OVERWRITE DIRECTORY
    '/Volumes/workspace/default/bakery_data/processed_bakery'
USING PARQUET
SELECT *
FROM workspace.default.bakery_cleaned;

-- COMMAND ----------

SELECT *
FROM read_files(
    '/Volumes/workspace/default/bakery_data/processed_bakery',
    format => 'parquet'
)
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Data Enrichment Using INNER JOIN

-- COMMAND ----------

SELECT
    b.FHRSID,
    b.BusinessName,
    b.LocalAuthorityName,
    b.HygieneRating,
    r.Scores.ConfidenceInManagement AS ManagementScore,
    r.Scores.Hygiene AS HygieneScore,
    r.Scores.Structural AS StructuralScore
FROM workspace.default.bakery_cleaned AS b
INNER JOIN workspace.default.food_businesses_raw AS r
    ON b.FHRSID = r.FHRSID
WHERE b.HygieneRating IS NOT NULL
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Extracting Individual Inspection Scores

-- COMMAND ----------

SELECT
    b.FHRSID,
    b.BusinessName,
    b.LocalAuthorityName,
    b.HygieneRating,
    r.Scores.ConfidenceInManagement AS ManagementScore,
    r.Scores.Hygiene AS HygieneScore,
    r.Scores.Structural AS StructuralScore
FROM workspace.default.bakery_cleaned AS b
INNER JOIN workspace.default.food_businesses_raw AS r
    ON b.FHRSID = r.FHRSID
WHERE b.HygieneRating IS NOT NULL
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Average Inspection Scores by City

-- COMMAND ----------

SELECT
    b.LocalAuthorityName AS City,
    COUNT(*) AS RatedBakeries,
    COUNT(r.Scores.Hygiene) AS AvailableHygieneScores,
    ROUND(AVG(r.Scores.ConfidenceInManagement), 2)
        AS AverageManagementScore,
    ROUND(AVG(r.Scores.Hygiene), 2)
        AS AverageHygieneScore,
    ROUND(AVG(r.Scores.Structural), 2)
        AS AverageStructuralScore
FROM workspace.default.bakery_cleaned AS b
INNER JOIN workspace.default.food_businesses_raw AS r
    ON b.FHRSID = r.FHRSID
WHERE b.HygieneRating IS NOT NULL
GROUP BY b.LocalAuthorityName
ORDER BY City;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 5.2 Parquet Dataset Validation
-- MAGIC
-- MAGIC The exported Parquet dataset is validated by
-- MAGIC comparing its record count with the cleaned
-- MAGIC bakery Delta table.

-- COMMAND ----------

SELECT
    'Delta' AS storage_format,
    COUNT(*) AS total_bakeries
FROM workspace.default.bakery_cleaned

UNION ALL

SELECT
    'Parquet' AS storage_format,
    COUNT(*) AS total_bakeries
FROM read_files(
    '/Volumes/workspace/default/bakery_data/processed_bakery/',
    format => 'parquet'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Performance Evaluation of XML and Parquet

-- COMMAND ----------

SELECT
    TRIM(LocalAuthorityName) AS City,
    COUNT(*) AS TotalBakeries,
    ROUND(AVG(TRY_CAST(RatingValue AS INT)), 2)
        AS AverageRating
FROM read_files(
    '/Volumes/workspace/default/bakery_data/bakery project/*.xml',
    format => 'xml',
    rowTag => 'EstablishmentDetail'
)
WHERE LOWER(TRIM(BusinessName)) RLIKE
'bakery|bakeries|bakers|bakehouse|patisserie|pâtisserie'
GROUP BY TRIM(LocalAuthorityName)
ORDER BY City;

-- COMMAND ----------

SELECT
    LocalAuthorityName AS City,
    COUNT(*) AS TotalBakeries,
    ROUND(AVG(HygieneRating), 2) AS AverageRating
FROM read_files(
    '/Volumes/workspace/default/bakery_data/processed_bakery',
    format => 'parquet'
)
GROUP BY LocalAuthorityName
ORDER BY City;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Analytics and Insights
-- MAGIC
-- MAGIC ### 6.1 Bakery Distribution by City
-- MAGIC
-- MAGIC The number of identified bakery establishments
-- MAGIC in each city is calculated to examine their
-- MAGIC geographical distribution.

-- COMMAND ----------

SELECT
    LocalAuthorityName AS City,
    COUNT(*) AS TotalBakeries
FROM workspace.default.bakery_cleaned
GROUP BY LocalAuthorityName
ORDER BY TotalBakeries DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 6.2 Average Hygiene Rating by City
-- MAGIC
-- MAGIC Average hygiene ratings are calculated to compare
-- MAGIC bakery hygiene performance across the five cities.

-- COMMAND ----------

SELECT
    LocalAuthorityName AS City,
    COUNT(*) AS TotalBakeries,
    COUNT(HygieneRating) AS RatedBakeries,
    ROUND(AVG(HygieneRating), 2) AS AverageRating
FROM workspace.default.bakery_cleaned
GROUP BY LocalAuthorityName
ORDER BY AverageRating DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Spark Query Execution Plan

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT
    LocalAuthorityName AS City,
    COUNT(*) AS TotalBakeries,
    COUNT(HygieneRating) AS RatedBakeries,
    ROUND(AVG(HygieneRating), 2) AS AverageRating
FROM workspace.default.bakery_cleaned
GROUP BY LocalAuthorityName
ORDER BY AverageRating DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 6.3 Hygiene Rating Distribution
-- MAGIC
-- MAGIC The distribution of numerical hygiene ratings
-- MAGIC is examined to identify common hygiene standards
-- MAGIC among bakery establishments.

-- COMMAND ----------

SELECT
    HygieneRating,
    COUNT(*) AS TotalBakeries
FROM workspace.default.bakery_cleaned
WHERE HygieneRating IS NOT NULL
GROUP BY HygieneRating
ORDER BY HygieneRating DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 6.4 Identification of Low-Rated Bakeries
-- MAGIC
-- MAGIC Bakery establishments with hygiene ratings below
-- MAGIC 3 are identified to highlight areas requiring
-- MAGIC hygiene improvements.

-- COMMAND ----------

SELECT
    BusinessName,
    LocalAuthorityName AS City,
    HygieneRating,
    RatingDate
FROM workspace.default.bakery_cleaned
WHERE HygieneRating < 3
ORDER BY HygieneRating ASC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 6.5 Non-Numerical Rating Status Analysis
-- MAGIC
-- MAGIC Non-numerical rating statuses are examined to
-- MAGIC understand why some bakery establishments
-- MAGIC do not have numerical hygiene ratings.

-- COMMAND ----------

SELECT
    RatingStatus,
    COUNT(*) AS TotalBakeries
FROM workspace.default.bakery_cleaned
WHERE HygieneRating IS NULL
GROUP BY RatingStatus
ORDER BY TotalBakeries DESC;