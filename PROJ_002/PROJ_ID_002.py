# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #PROJ_002 - Identify Eligible  Retinopathy & Cataract Cohort (2022–2026)
# MAGIC
# MAGIC Jira/Kaggle [Link](https://www.kaggle.com/datasets/shijo96john/eye-pathology-identification-cv-dataset)
# MAGIC
# MAGIC - Date: 12/23/2026
# MAGIC - Author: Anjali Sharma
# MAGIC - Code reviewer:  TBD
# MAGIC - Output: Output Sheet
# MAGIC - Description: For Business Context - The clinical team is planning a Phase III ophthalmology study targeting adult patients with non-proliferative diabetic retinopathy (NPDR) and related retinal pathologies. We need a step-by-step attrition funnel and baseline breakdown to evaluate site/patient feasibility across our database.
# MAGIC
# MAGIC Analysis Steps (Attrition Funnel)
# MAGIC Data Preparation & Standardization
# MAGIC 1. Report the total raw eye-level records and distinct patient_guid count as the baseline.
# MAGIC
# MAGIC 2. Data Quality & Completeness Filter
# MAGIC Of Step 1. Filter out records with null/invalid patient_guid, missing laterality_code, or unparseable age / diagnosis_date. Report the remaining eye records, distinct patients, and exact attrition count.
# MAGIC
# MAGIC 3. Study Window Eligibility (Date Filter)
# MAGIC Of Step 2. Restrict the cohort to records with a diagnosis_date within the active 5-year lookback window: 2022-01-01 through 2026-12-31. Report the distinct patient count and eye count.
# MAGIC
# MAGIC 4. Adult Age Criteria
# MAGIC Of Step 3. Filter to patients aged 40 to 75 years (inclusive) at the time of diagnosis. Report distinct patient count and eye count.
# MAGIC
# MAGIC 5. Exclude Healthy/Normal Fundus Eyes
# MAGIC Of Step 4. Exclude eye-level records where condition_code contains "normal fundus". Retain only eyes with at least one documented pathology. Report remaining eye records and distinct patients.
# MAGIC
# MAGIC 6. Primary Target Condition Identification
# MAGIC Of Step 5. Filter the remaining pathological eyes to those containing "non proliferative retinopathy" or "nonproliferative retinopathy" (handles spacing variations in your raw keywords). Report distinct patients and eye count.
# MAGIC
# MAGIC 7. Exclusion Criteria (Comorbid Eye Pathologies)
# MAGIC Of Step 6. Exclude any patient (patient_guid level) who has "cataract" or "pathological myopia" documented in either eye in Step 5, as these confound the study endpoint. Report the final eligible patient count and eye count after exclusions.
# MAGIC
# MAGIC 8. Earliest Index Date & Recency Check
# MAGIC Of Step 7. For each eligible patient, assign an index_date equal to their earliest qualifying diagnosis_date (using a window function or groupBy). Flag patients whose index_date falls in 2025–2026 as "Recent Active."
# MAGIC
# MAGIC 9. Final Demographic & Feasibility Summary Table
# MAGIC Of Step 8. Produce a final summary table of the qualified cohort broken down by gender, age bands (40–49, 50–59, 60–69, 70–75)
# MAGIC

# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

# MAGIC %%capture
# MAGIC %pip install kagglehub

# COMMAND ----------

import os
from typing import Final
import kagglehub
import shutil

# COMMAND ----------

import pyspark.sql.functions as f
from databricks.sdk.service import workspace
from pyspark.sql import SparkSession
from pyspark.sql.window import Window

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions","auto")

# COMMAND ----------

USERNAME : Final = spark.sql("select current_user() as user").collect()[0]['user'] 

# COMMAND ----------

# Download latest version (returns the local path on the driver)
path = kagglehub.dataset_download("shijo96john/eye-pathology-identification-cv-dataset")
print("Path to dataset files:", path)

# Check what files are inside (to find the exact CSV filename)
print("Files:", os.listdir(path))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Data

# COMMAND ----------

# 1. Create the volume if it doesn't exist yet
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.eye_data")

# 2. Copy the downloaded CSV from the temp driver path to the Volume
volume_path = "/Volumes/workspace/default/eye_data/clean_eye_dataset.csv"
shutil.copy(f"{path}/clean_eye_dataset.csv", volume_path)

# Read directly with PySpark
patient = spark.read.csv(volume_path, header=True)
# display(patient)

# COMMAND ----------

# display(patient)

# COMMAND ----------

# MAGIC %md
# MAGIC ##  Data Preparation

# COMMAND ----------

# renaming columns
patient_left_eye_cohort = (
    patient
    .filter(f.col("Left-Fundus").isNotNull())
    .withColumnRenamed("ID", "patient_guid")
    .withColumnRenamed("Patient Age", "age")
    .withColumnRenamed("Patient Sex", "gender")
    .withColumnRenamed("Left-Diagnostic Keywords", "condition_code")
    .withColumn("laterality_code", f.lit("1"))
    .select(
        "patient_guid",
        "age",
        "gender",
        "laterality_code",
        "condition_code"
    )
)

# COMMAND ----------

patient_right_eye_cohort = (
    patient
    .filter(f.col("Right-Fundus").isNotNull())
    .withColumnRenamed("ID", "patient_guid")
    .withColumnRenamed("Patient Age", "age")
    .withColumnRenamed("Patient Sex", "gender")
    .withColumnRenamed("Right-Fundus", "laterality_code")
    .withColumnRenamed("Right-Diagnostic Keywords", "condition_code")
    .withColumn("laterality_code", f.lit("2"))
    ).select(
        "patient_guid",
        "age",
        "gender",
        "laterality_code",
        "condition_code"
    )

# COMMAND ----------

patient_cohort = (
    patient_left_eye_cohort
    .select(
        "patient_guid",
        "age",
        "gender",
        "laterality_code",
        "condition_code"
    ).unionByName(
        patient_right_eye_cohort
        .select(
        "patient_guid",
        "age",
        "gender",
        "laterality_code",
        "condition_code"
        )
    )
)


# COMMAND ----------

start_date = f.to_date(f.lit("2020-01-01"))

# Total days between 2020-01-01 and 2026-12-31 is 2556
patient_cohort = patient_cohort.withColumn(
    "condition_date",
    f.date_add(start_date, (f.rand(seed=42) * 2557).cast("int"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Constants

# COMMAND ----------

# Step_3
START_DATE = "2022-01-01"
END_DATE = "2026-12-31"

# Step_4
MIN_AGE =  40
MAX_AGE =  75

# Step_8
WINDOW_START_DATE = "2025-01-01"
WINDOW_END_DATE = "2026-12-31"

# Step_9
AGE_40, AGE_49 = 40, 49
AGE_50, AGE_59 = 50, 59
AGE_60, AGE_69 = 60, 69
AGE_70, AGE_75 = 70, 75

# COMMAND ----------

# MAGIC %md
# MAGIC ## Study

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Report the total raw eye-level records and distinct patient_guid count as the baseline.
# MAGIC

# COMMAND ----------

step_1_n = (
    patient_cohort
    .agg(
        f.countDistinct("patient_guid","laterality_code").alias("N_eyes"),
        f.countDistinct("patient_guid").alias("N_patients")
    )
    .withColumn("step_num", f.lit(1))
    .withColumn("description", f.lit("Baseline raw eye-level records"))
)

display(step_1_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Filter out records with null/invalid patient_guid, missing laterality_code, or unparseable age / diagnosis_date. 
# MAGIC - Report the remaining eye records, distinct patients, and exact attrition count.
# MAGIC

# COMMAND ----------

step_2_cohort = (
    patient_cohort
    .filter(
        f.col("patient_guid").isNotNull() & (f.trim(f.col("patient_guid")) != "") &
        f.col("laterality_code").isNotNull() &
        f.col("age").cast("int").isNotNull() & (f.col("age").cast("int") >= 0)
        & f.to_date(f.col("condition_date")).isNotNull()
    )
)

step_2_n = (
    step_2_cohort
    .agg(
        f.countDistinct("patient_guid", "laterality_code").alias("N_eyes"),
        f.countDistinct("patient_guid").alias("N_patients")
    )
    .withColumn("step_num", f.lit(2))
    .withColumn("description", f.lit("Data quality & completeness filter"))
)

display(step_2_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Study Window Eligibility (Date Filter) 
# MAGIC - Of Step 2. Restrict the cohort to records with a diagnosis_date within the active 5-year lookback window: 2022-01-01 through 2026-12-31.

# COMMAND ----------

step_3_cohort = (
    step_2_cohort
    .filter(
        (f.col("condition_date").between(START_DATE, END_DATE))
    )
)

step_3_n = (
    step_3_cohort
    .agg(
        f.countDistinct("patient_guid", "laterality_code").alias("N_eyes"),
        f.countDistinct("patient_guid").alias("N_patients")
    )
    .withColumn("step_num", f.lit(3))
    .withColumn("description", f.lit("Study window eligibility (2022-2026)"))
)

display(step_3_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Age Criteria 
# MAGIC - Of Step 3. Filter to patients aged 40 to 75 years (inclusive) at the time of diagnosis.

# COMMAND ----------

step_4_cohort = (
    step_3_cohort
    .filter(
        (f.col("age").between(MIN_AGE, MAX_AGE))
    )
)

step_4_n = (
    step_4_cohort
    .agg(
        f.countDistinct("patient_guid", "laterality_code").alias("N_eyes"),
        f.countDistinct("patient_guid").alias("N_patients")
    )
    .withColumn("step_num", f.lit(4))
    .withColumn("description", f.lit("Adult age criteria (40-75 years)"))
)

display(step_4_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Exclude Healthy/Normal Fundus Eyes 
# MAGIC - Of Step 4. Exclude eye-level records where condition_code contains "normal fundus". Retain only eyes with at least one documented pathology. Report remaining eye records and distinct patients.

# COMMAND ----------

step_5_cohort = (
    step_4_cohort
    .filter(
        (~f.lower(f.col("condition_code")).ilike("%normal fundus%"))
    )
)

step_5_n = (
    step_5_cohort
    .agg(
        f.countDistinct("patient_guid", "laterality_code").alias("N_eyes"),
        f.countDistinct("patient_guid").alias("N_patients")
    )
    .withColumn("step_num", f.lit(5))
    .withColumn("description", f.lit("Exclude normal fundus eyes"))
)

display(step_5_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6. Primary Target Condition Identification 
# MAGIC - Of Step 5. Filter the remaining pathological eyes to those containing "non proliferative retinopathy" or "nonproliferative retinopathy" (handles spacing variations in your raw keywords). Report distinct patients & eye counts

# COMMAND ----------

step_6_cohort = (
    step_5_cohort
    .filter(
        (f.lower(f.col("condition_code")).ilike("%non proliferative retinopathy%")) | 
        (f.lower(f.col("condition_code")).ilike("%nonproliferative retinopathy%"))
    )
)

step_6_n = (
    step_6_cohort
    .agg(
        f.countDistinct("patient_guid", "laterality_code").alias("N_eyes"),
        f.countDistinct("patient_guid").alias("N_patients")
    )
    .withColumn("step_num", f.lit(6))
    .withColumn("description", f.lit("Primary target: non-proliferative retinopathy"))
)

display(step_6_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7. Exclusion Criteria (Comorbid Eye Pathologies) 
# MAGIC - Of Step 6. Exclude any patient (patient_guid level) who has "cataract" or "pathological myopia" documented in either eye in Step 5, as these confound the study endpoint. Report the final eligible patient and eye count after exclusions.

# COMMAND ----------

exclusion_cohort = (
    step_6_cohort
    .filter(
        (f.lower(f.col("condition_code")).ilike("%cataract%")) | 
        (f.lower(f.col("condition_code")).ilike("%pathological myopia%"))
    ) 
)


step_7_cohort = (
    step_6_cohort
    .join(
        exclusion_cohort,
        on="patient_guid",
        how="leftanti"
        )
    )

step_7_n = (
    step_7_cohort
    .agg(
        f.countDistinct("patient_guid", "laterality_code").alias("N_eyes"),
        f.countDistinct("patient_guid").alias("N_patients")
    )
    .withColumn("step_num", f.lit(7))
    .withColumn("description", f.lit("Exclude cataract / pathological myopia"))
)

display(step_7_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8. Earliest Index Date & Recency Check 
# MAGIC - Of Step 7. For each eligible patient, assign an index_date equal to their earliest qualifying diagnosis_date (using a window function or groupBy). Flag patients whose index_date falls in 2025–2026 as "Recent Active."

# COMMAND ----------

w = Window.partitionBy("patient_guid","laterality_code").orderBy("condition_date")

step_8_window = (
    step_7_cohort
    .withColumn("rank", f.row_number().over(w))
    .filter(f.col("rank") == 1)
    .filter(f.col("condition_date").between(WINDOW_START_DATE, WINDOW_END_DATE))
    .withColumn("recent_active",f.lit("Recent Active"))
)


step_8_n = (
    step_8_window
    .agg(
        f.countDistinct("patient_guid", "laterality_code").alias("N_eyes"),
        f.countDistinct("patient_guid").alias("N_patients")
    )
    .withColumn("step_num", f.lit(8))
    .withColumn("description", f.lit("Earliest index date & recency check"))
)

display(step_8_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9. Final Demographic & Feasibility Summary Table 
# MAGIC - Of Step 8. Produce a final summary table of the qualified cohort broken down by gender, age bands (40–49, 50–59, 60–69, 70–75)

# COMMAND ----------

step_9 = (
    step_8_window
    .withColumn(
        "age_group",
        f.when(f.col("age").between(AGE_40, AGE_49), "40-49")
         .when(f.col("age").between(AGE_50, AGE_59), "50-59")
         .when(f.col("age").between(AGE_60, AGE_69), "60-69")
         .when(f.col("age").between(AGE_70, AGE_75), "70-75")
         .otherwise("Out of Range")
    )
    .groupBy("gender", "age_group")
    .agg(
        f.countDistinct("patient_guid", "laterality_code").alias("N_eyes"),
        f.countDistinct("patient_guid").alias("N_patients")
    )
    .orderBy("gender", "age_group")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Attrition Funnel

# COMMAND ----------

# Combine all steps into one final table
final_summary = (
    step_1_n
    .unionByName(step_2_n)
    .unionByName(step_3_n)
    .unionByName(step_4_n)
    .unionByName(step_5_n)
    .unionByName(step_6_n)
    .unionByName(step_7_n)
    .unionByName(step_8_n)
    .select("step_num", "description", "N_patients", "N_eyes")
    .orderBy("step_num")
)

display(final_summary)

# COMMAND ----------

# Of 8 - Summary By Age Group and Gender
display(step_9)
