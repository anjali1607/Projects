# Databricks notebook source
# MAGIC %md
# MAGIC # PROJ_003 - Clinical Trial Feasibility & Attrition Funnel for Non-Proliferative Diabetic Retinopathy (NPDR)
# MAGIC
# MAGIC Jira/Kaggle- Created dummy dataset
# MAGIC
# MAGIC - Date: 12/26/2026
# MAGIC - Author: Anjali Sharma
# MAGIC - Code reviewer: TBD
# MAGIC - Output: Step 6 Feasibility Funnel & Breakdown (`df_scaled` from Cell 8)
# MAGIC - Description: For Business Context - Clinical Trial Feasibility & Attrition Funnel for Non-Proliferative Diabetic Retinopathy (NPDR)
# MAGIC
# MAGIC Analysis Steps (Step 6 Feasibility Scope)
# MAGIC Baseline & Upstream Alignment (Steps 1–5)
# MAGIC 1. Baseline Cohort: Report total raw eye-level records and distinct `patient_guid` count from `df_scaled` (100,000 rows / 40,000 patients).
# MAGIC 2. Data Quality & Completeness Filter: Of Step 1, exclude null/blank `patient_guid` or `laterality_code`, missing `age`, and null/unparseable `diagnosis_date` (`yyyy-MM-dd`). Report remaining eyes, distinct patients, and attrition count.
# MAGIC 3. Study Window Eligibility: Of Step 2, retain records with `diagnosis_date` between `2022-01-01` and `2026-12-31`. Report distinct patients and eye count.
# MAGIC 4. Adult Age Criteria: Of Step 3, restrict to `age` 40–75 inclusive. Report distinct patients and eye count.
# MAGIC 5. Exclude Healthy/Normal Fundus Eyes: Of Step 4, filter out records where `condition_code` contains `"normal fundus"` (case-insensitive). Report remaining pathological eyes and distinct patients.
# MAGIC
# MAGIC Step 6 Feasibility Validation
# MAGIC 6. Primary Target Condition Identification (Feasibility Check): Of Step 5, normalize hyphens, underscores, and extra whitespace on `condition_code`, then evaluate:
# MAGIC    - **Spec mode (`USE_SPEC_KEYWORDS = True`):** Match `"non proliferative retinopathy"` or `"nonproliferative retinopathy"` (expected 0 matches on Cell 8's dummy data, confirming the generator gap).
# MAGIC    - **Proxy mode (`USE_SPEC_KEYWORDS = False`):** Match `"diabetic retinopathy"` to confirm filter wiring, patient-vs.-eye aggregation, and `laterality_code` breakdown on `df_scaled`.
# MAGIC 7. Handoff Readiness Check: Confirm `step6_df` preserves `patient_guid` and `laterality_code` granularity without mutating `step5_df`, so Step 7 comorbid exclusions (`"cataract"` / `"pathological myopia"`) and Step 8 `index_date` / `"Recent Active"` flags can be appended cleanly.

# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from typing import Final
from pyspark.sql import functions as f
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    ArrayType,
)

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions","auto")

# COMMAND ----------

# Toggle False to inspect matching rows on Cell 8's synthetic df_scaled;
# set True to enforce the exact Step 6 spec keywords.
USE_SPEC_KEYWORDS = True

# COMMAND ----------

# 1. Scale up using pure PySpark (100,000 eye records)
n_rows = 100_000
num_patients = 40_000  # Multiple eye records per patient

conditions_arr = f.array(
    f.lit("normal fundus"),
    f.lit("Normal Fundus"),
    f.lit("cataract"),
    f.lit("glaucoma"),
    f.lit("diabetic retinopathy"),
    f.lit("age-related macular degeneration"),
    f.lit("hypertensive retinopathy"),
    f.lit("myopia"),
    f.lit("normal fundus, cataract"),
    f.lit("glaucoma, cataract"),
    f.lit("  diabetic retinopathy  "),
    f.lit(""),
)

laterality_arr = f.array(
    f.lit("OD"), f.lit("OS"), f.lit("OU"), f.lit("left"), f.lit("right")
)
gender_arr = f.array(f.lit("Male"), f.lit("Female"), f.lit("Other"))
severity_arr = f.array(f.lit("mild"), f.lit("moderate"), f.lit("severe"), f.lit("none"))
meds_arr = f.array(
    f.lit("latanoprost"), f.lit("timolol"), f.lit("brimonidine"), f.lit("anti-VEGF")
)

# Base DataFrame
df_base = (
    spark.range(0, n_rows)
    .withColumn("patient_num", (f.col("id") % num_patients) + 1)
    .withColumn("patient_guid", f.format_string("PT-%06d", f.col("patient_num")))
    .withColumn(
        "age",
        f.when(f.rand(seed=1) < 0.03, f.lit(None).cast("int"))
        .when(
            f.rand(seed=2) < 0.02, (f.rand(seed=3) * 12 + 5).cast("int")
        )  # Pediatric edge cases
        .otherwise((f.rand(seed=4) * 50 + 35).cast("int")),
    )
    .withColumn(
        "gender",
        f.when(f.rand(seed=5) < 0.02, f.lit(None)).otherwise(
            f.element_at(gender_arr, (f.rand(seed=6) * 3 + 1).cast("int"))
        ),
    )
    .withColumn(
        "laterality_code",
        f.when(f.rand(seed=7) < 0.02, f.lit(None)).otherwise(
            f.element_at(laterality_arr, (f.rand(seed=8) * 5 + 1).cast("int"))
        ),
    )
    .withColumn(
        "condition_code",
        f.when(f.rand(seed=9) < 0.03, f.lit(None)).otherwise(
            f.element_at(conditions_arr, (f.rand(seed=10) * 12 + 1).cast("int"))
        ),
    )
    .withColumn(
        "diagnosis_date",
        f.when(f.rand(seed=11) < 0.03, f.lit(None)).otherwise(
            f.date_format(
                f.date_add(f.lit("2020-01-01"), (f.rand(seed=12) * 2556).cast("int")),
                "yyyy-MM-dd",
            )
        ),
    )
)

# 2. Add a nested JSON string column (clinical_notes_json) using to_json()
df_scaled = df_base.withColumn(
    "clinical_notes_json",
    f.to_json(
        f.struct(
            f.round(f.rand(seed=13) * 20 + 10, 1).alias(
                "iop"
            ),  # Intraocular pressure
            f.element_at(severity_arr, (f.rand(seed=14) * 4 + 1).cast("int")).alias(
                "severity"
            ),
            f.struct(
                f.lit("20/").alias("numerator_prefix"),
                (
                    f.element_at(
                        f.array(f.lit(20), f.lit(30), f.lit(40), f.lit(50), f.lit(100)),
                        (f.rand(seed=15) * 5 + 1).cast("int"),
                    )
                ).alias("denominator"),
            ).alias("visual_acuity"),
            f.slice(
                f.shuffle(meds_arr), 1, (f.rand(seed=16) * 2).cast("int") + 1
            ).alias("medications"),
        )
    ),
).drop("id", "patient_num")

print(f"Total rows: {df_scaled.count():,}")
print(f"Distinct patients: {df_scaled.select('patient_guid').distinct().count():,}")
display(df_scaled.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Study

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Baseline raw eye-level records & distinct patients

# COMMAND ----------

step1_df = df_scaled
step1_eyes = step1_df.count()
step1_patients = step1_df.select("patient_guid").distinct().count()


# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Data Quality & Completeness Filter (of Step 1)
# MAGIC

# COMMAND ----------

step2_df = step1_df.filter(
    f.col("patient_guid").isNotNull()
    & (f.trim(f.col("patient_guid")) != "")
    & f.col("laterality_code").isNotNull()
    & (f.trim(f.col("laterality_code")) != "")
    & f.col("age").isNotNull()
    & f.col("diagnosis_date").isNotNull()
    & f.to_date(f.col("diagnosis_date"), "yyyy-MM-dd").isNotNull()
)

step2_eyes = step2_df.count()
step2_patients = step2_df.select("patient_guid").distinct().count()
step2_attrition_eyes = step1_eyes - step2_eyes

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Study Window Eligibility (2022-01-01 through 2026-12-31)

# COMMAND ----------

step3_df = step2_df.withColumn(
    "diag_dt", f.to_date(f.col("diagnosis_date"), "yyyy-MM-dd")
).filter(
    (f.col("diag_dt") >= f.lit("2022-01-01"))
    & (f.col("diag_dt") <= f.lit("2026-12-31"))
)
step3_eyes = step3_df.count()
step3_patients = step3_df.select("patient_guid").distinct().count()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Adult Age Criteria (40 to 75 inclusive)

# COMMAND ----------

step4_df = step3_df.filter((f.col("age") >= 40) & (f.col("age") <= 75))
step4_eyes = step4_df.count()
step4_patients = step4_df.select("patient_guid").distinct().count()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Exclude Healthy / Normal Fundus Eyes

# COMMAND ----------

cond_norm = f.lower(f.coalesce(f.col("condition_code"), f.lit("")))
step5_df = step4_df.filter(~cond_norm.contains("normal fundus"))
step5_eyes = step5_df.count()
step5_patients = step5_df.select("patient_guid").distinct().count()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6. Primary Target Condition Identification (of Step 5)

# COMMAND ----------

cond_clean = f.regexp_replace(
    f.lower(f.coalesce(f.col("condition_code"), f.lit(""))),
    r"[-_]+",
    " ",
)
cond_clean = f.regexp_replace(cond_clean, r"\s+", " ")

if USE_SPEC_KEYWORDS:
    target_cond = cond_clean.contains("non proliferative retinopathy") | cond_clean.contains(
        "nonproliferative retinopathy"
    )
else:
    # Feasibility proxy for Cell 8's synthetic values
    target_cond = cond_clean.contains("diabetic retinopathy")

step6_df = step5_df.withColumn("is_npdr_candidate", target_cond).filter(
    f.col("is_npdr_candidate")
)
step6_eyes = step6_df.count()
step6_patients = step6_df.select("patient_guid").distinct().count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Attrition Funnel

# COMMAND ----------

# Feasibility summary table
funnel_rows = [
    ("Step 1: Baseline", step1_eyes, step1_patients, step1_eyes - step1_eyes),
    ("Step 2: Completeness", step2_eyes, step2_patients, step2_attrition_eyes),
    ("Step 3: Date Window", step3_eyes, step3_patients, step2_eyes - step3_eyes),
    ("Step 4: Age 40-75", step4_eyes, step4_patients, step3_eyes - step4_eyes),
    ("Step 5: Exclude Normal", step5_eyes, step5_patients, step4_eyes - step5_eyes),
    ("Step 6: Target Cond.", step6_eyes, step6_patients, step5_eyes - step6_eyes),
]

funnel_summary = spark.createDataFrame(
    funnel_rows,
    ["step", "eye_records", "distinct_patients", "attrition_eyes_from_prev"],
)
display(funnel_summary)

