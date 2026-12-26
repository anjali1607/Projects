# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC %md #PROJ_004 - US Ophthalmology Clinical Site & Surveillance Pipeline (CDC VEHSS – Medicare FFS 2022)
# MAGIC
# MAGIC CDC VEHSS API [Link](https://data.cdc.gov/resource/e28h-tx85.csv)
# MAGIC
# MAGIC - Date: 12/26/2026
# MAGIC - Author: Anjali Sharma
# MAGIC - Code reviewer: TBD
# MAGIC - Output: Output Sheet
# MAGIC - Description: For Business Context - The clinical/commercial team is evaluating US site selection and patient pool feasibility for an ophthalmology study using population-level 2022 Medicare Fee-for-Service (FFS) surveillance data from the CDC Vision and Eye Health Surveillance System (VEHSS). We need a step-by-step data filtering funnel and state/demographic breakdown to identify high-burden geographies and target subpopulations.
# MAGIC
# MAGIC Analysis Steps (Feasibility Funnel)
# MAGIC Data Preparation & Standardization
# MAGIC 1. Report the total raw row count, distinct `locationabbr` (states/territories), and distinct `topic` / `category` / `question` values as the baseline.
# MAGIC
# MAGIC 2. Data Quality & Numeric Type Casting
# MAGIC Of Step 1. Cast `data_value`, `low_confidence_limit`, `high_confidence_limit`, `numerator`, and `sample_size` from strings to numeric types (`double`/`int`). Exclude rows where `data_value` or `numerator` is null or suppressed (check `data_value_footnote_symbol` / `data_value_footnote`). Report the remaining record count and exact attrition count.
# MAGIC
# MAGIC 3. Geographic Level Filter (State-Level Scope)
# MAGIC Of Step 2. Filter to `geographiclevel = 'State'` (excluding National aggregates or territories if out of scope) so state rankings are apples-to-apples without double-counting. Report remaining rows and distinct states.
# MAGIC
# MAGIC 4. Primary Target Condition Filter
# MAGIC Of Step 3. Filter `topic` / `category` / `question` to the target eye health condition(s) of interest (e.g., *Eye Health Conditions* — *Retinal Detachment and Defects* or diabetic retinopathy/glaucoma depending on protocol). Report remaining rows and distinct `question` values.
# MAGIC
# MAGIC 5. Demographic Scope (Avoid Double-Counting Totals)
# MAGIC Of Step 4. Separate rollup rows (`ageid = 'AGEALL'`, `genderid = 'GALL'`, `raceethnicityid = 'ALLRACE'`, `riskfactorid = 'RFALL'`) from granular strata so totals are not double-counted. Report both the overall baseline totals and the granular demographic breakdowns.
# MAGIC
# MAGIC 6. Risk Factor Segmentation
# MAGIC Of Step 5. Compare target condition prevalence (`data_value`) and `numerator` across `riskfactor` and `riskfactorresponse` (e.g., Diabetes `RFDM` / Hypertension `RFHT` vs. `RFALL`) to assess high-risk subpopulation density.
# MAGIC
# MAGIC 7. Top Target Geographies (Site Selection Ranking)
# MAGIC Of Step 6. Rank states (`locationabbr`, `locationdesc`) by estimated affected patient count (`numerator`) and crude prevalence (`data_value` with 95% confidence limits). Highlight the top 10 states for potential trial site targeting or market sizing.
# MAGIC
# MAGIC 8. Final Demographic & Feasibility Summary Table
# MAGIC Of Step 7. Produce a final summary table of the target condition broken down by `age`, `sex`, and `raceethnicity` across the top priority states, including `numerator`, `sample_size`, `data_value`, and confidence intervals.

# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

# MAGIC %pip install pyyaml

# COMMAND ----------

import logging
import os
from pathlib import Path
from typing import Any, Final

import requests
import yaml
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as f

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("PROJ_004_VEHSS")

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "auto")


def load_config(config_path: str = "config.yaml") -> dict[str, Any]:
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found at: {path.resolve()}")
    with path.open("r", encoding="utf-8") as cfg_file:
        return yaml.safe_load(cfg_file)


config = load_config("config.yaml")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Unity Catalog & Storage Config

# COMMAND ----------

CATALOG: Final[str] = config["storage"]["catalog"]
SCHEMA: Final[str] = config["storage"]["schema"]
VOLUME_NAME: Final[str] = config["storage"]["volume_name"]
VOLUME_DIR: Final[str] = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME_NAME}"
RAW_CSV_PATH: Final[str] = f"{VOLUME_DIR}/{config['storage']['raw_filename']}"

BRONZE_TABLE: Final[str] = f"{CATALOG}.{SCHEMA}.{config['tables']['bronze']}"
SILVER_TABLE: Final[str] = f"{CATALOG}.{SCHEMA}.{config['tables']['silver']}"
GOLD_FUNNEL_TABLE: Final[str] = f"{CATALOG}.{SCHEMA}.{config['tables']['gold_funnel']}"
GOLD_STATES_TABLE: Final[str] = f"{CATALOG}.{SCHEMA}.{config['tables']['gold_states']}"
GOLD_DEMO_TABLE: Final[str] = f"{CATALOG}.{SCHEMA}.{config['tables']['gold_demo']}"

# CDC Socrata API Config
API_BASE_URL: Final[str] = config["api"]["base_url"]
TARGET_YEAR: Final[int] = config["api"]["target_year"]
PAGE_LIMIT: Final[int] = config["api"]["page_limit"]
TIMEOUT_SECONDS: Final[int] = config["api"]["timeout_seconds"]
FORCE_REDOWNLOAD: Final[bool] = config["api"]["force_redownload"]

# Feasibility Protocol Constants
TARGET_GEO_LEVEL: Final[str] = config["protocol"]["target_geo_level"]
TARGET_TOPIC: Final[str] = config["protocol"]["target_topic"]
TARGET_CATEGORY: Final[str] = config["protocol"]["target_category"]
TOP_N_STATES: Final[int] = config["protocol"]["top_n_states"]

# Rollup IDs
ROLLUP_AGE_ID: Final[str] = config["protocol"]["rollups"]["age_id"]
ROLLUP_GENDER_ID: Final[str] = config["protocol"]["rollups"]["gender_id"]
ROLLUP_RACE_ID: Final[str] = config["protocol"]["rollups"]["race_id"]
ROLLUP_RF_ID: Final[str] = config["protocol"]["rollups"]["risk_factor_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC - Note : 
# MAGIC - Default Catalog Structure goes like workspace >> default >> Volumes >> vehss_data >> vehss_2022.csv
# MAGIC - Spark access the volumes like "/Volumes/workspace/default/vehss_data/vehss_2022.csv"(appends volume first)
# MAGIC - The path is a file-system mount point (used by code): When Python, Spark, or SQL reads a file, it needs a fixed root prefix at the very start to know what kind of storage you are asking for. Putting /Volumes/ first tells Databricks immediately: "Treat this entire path as a Unity Catalog Volume file path, not a local disk path like /tmp/ and not a SQL table."

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Data

# COMMAND ----------

def create_http_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(total=3, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retries))
    return session


def download_vehss_csv(output_path: str, year: int, page_limit: int) -> None:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME_NAME}")

    if os.path.exists(output_path) and not FORCE_REDOWNLOAD:
        logger.info("File already exists at %s. Skipping download.", output_path)
        return

    session = create_http_session()
    offset = 0
    total_bytes = 0

    with open(output_path, "wb") as out_file:
        while True:
            params = {
                "$where": f"yearstart = {year}",
                "$limit": page_limit,
                "$offset": offset,
            }
            logger.info("Fetching offset=%d, limit=%d ...", offset, page_limit)
            resp = session.get(API_BASE_URL, params=params, stream=True, timeout=120)
            resp.raise_for_status()

            lines = resp.iter_lines()
            try:
                header = next(lines)
            except StopIteration:
                break

            # Write header only on the first page
            if offset == 0:
                out_file.write(header + b"\n")
                total_bytes += len(header) + 1

            row_count = 0
            for line in lines:
                if line:
                    out_file.write(line + b"\n")
                    total_bytes += len(line) + 1
                    row_count += 1

            logger.info("Fetched %d rows in page.", row_count)
            if row_count < page_limit:
                break
            offset += page_limit

    logger.info("Download complete: %.2f MB written to %s", total_bytes / (1024 * 1024), output_path)


download_vehss_csv(RAW_CSV_PATH, TARGET_YEAR, PAGE_LIMIT)


# COMMAND ----------

# MAGIC %md
# MAGIC ##  Data Preparation

# COMMAND ----------

raw_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")  # Keep raw strings in Bronze for schema stability
    .csv(RAW_CSV_PATH)
)

# Standardize column names to lowercase
raw_df = raw_df.toDF(*[c.strip().lower() for c in raw_df.columns])

raw_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(BRONZE_TABLE)
bronze_df = spark.read.table(BRONZE_TABLE)
logger.info("Bronze table saved: %s", BRONZE_TABLE)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Funnel Helper Function

# COMMAND ----------

def log_funnel_step(df: DataFrame, step_num: int, description: str) -> DataFrame:
    return (
        df.agg(
            f.count("*").alias("row_count"),
            f.countDistinct("locationabbr").alias("distinct_locations"),
            f.countDistinct("topic").alias("distinct_topics"),
            f.countDistinct("category").alias("distinct_categories"),
            f.countDistinct("question").alias("distinct_questions"),
        )
        .withColumn("step_num", f.lit(step_num))
        .withColumn("description", f.lit(description))
        .select(
            "step_num",
            "description",
            "row_count",
            "distinct_locations",
            "distinct_topics",
            "distinct_categories",
            "distinct_questions",
        )
    )
    

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Baseline Raw Metrics

# COMMAND ----------

step_1_n = log_funnel_step(bronze_df, 1, "Baseline raw 2022 Medicare FFS records")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Data Quality & Numeric Type Casting (Silver Layer)

# COMMAND ----------

numeric_cols = [
    "data_value",
    "low_confidence_limit",
    "high_confidence_limit",
    "numerator",
    "sample_size",
]

silver_df = bronze_df
for col_name in numeric_cols:
    if col_name in silver_df.columns:
        silver_df = silver_df.withColumn(col_name, f.expr(f"try_cast({col_name} as double)"))

step_2_df = silver_df.filter(
    f.col("data_value").isNotNull()
    & f.col("numerator").isNotNull()
    & (f.col("data_value_footnote_symbol").isNull() | (f.trim(f.col("data_value_footnote_symbol")) == ""))
)

step_2_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)
step_2_n = log_funnel_step(step_2_df, 2, "Valid numeric metrics & non-suppressed rows")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Geographic Level Filter (State-Level Scope)

# COMMAND ----------

step_3_df = step_2_df.filter(f.col("geographiclevel") == TARGET_GEO_LEVEL)
step_3_n = log_funnel_step(step_3_df, 3, f"Geographic filter: {TARGET_GEO_LEVEL}-level only")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Primary Target Condition Filter

# COMMAND ----------

step_4_df = step_3_df.filter(
    (f.col("topic") == TARGET_TOPIC)
    & (f.col("category") == TARGET_CATEGORY)
)
step_4_n = log_funnel_step(step_4_df, 4, f"Target condition: {TARGET_CATEGORY}")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5: Separate Overall Rollups vs. Granular Strata (Avoid Double-Counting)

# COMMAND ----------

overall_rollup_df = step_4_df.filter(
    (f.col("ageid") == ROLLUP_AGE_ID)
    & (f.col("genderid") == ROLLUP_GENDER_ID)
    & (f.col("raceethnicityid") == ROLLUP_RACE_ID)
    & (f.col("riskfactorid") == ROLLUP_RF_ID)
)

granular_df = step_4_df.filter(
    ~(
        (f.col("ageid") == ROLLUP_AGE_ID)
        & (f.col("genderid") == ROLLUP_GENDER_ID)
        & (f.col("raceethnicityid") == ROLLUP_RACE_ID)
        & (f.col("riskfactorid") == ROLLUP_RF_ID)
    )
)

step_5_n = log_funnel_step(overall_rollup_df, 5, "State-level overall rollups (no double-counting)")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6: Risk Factor Segmentation (All Ages/Sex/Race, broken down by Risk Factor)

# COMMAND ----------

risk_factor_summary = (
    step_4_df.filter(
        (f.col("ageid") == ROLLUP_AGE_ID)
        & (f.col("genderid") == ROLLUP_GENDER_ID)
        & (f.col("raceethnicityid") == ROLLUP_RACE_ID)
    )
    .groupBy("riskfactor", "riskfactorresponse")
    .agg(
        f.sum("numerator").alias("total_affected_patients"),
        f.sum("sample_size").alias("total_sample_size"),
        f.round(f.avg("data_value"), 2).alias("avg_prevalence_pct"),
    )
    .orderBy(f.desc("total_affected_patients"))
)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7: Top Target Geographies (Site Selection Ranking)

# COMMAND ----------

state_rank_window = Window.orderBy(f.desc("total_affected_patients"))

top_states_df = (
    overall_rollup_df
    .groupBy("locationabbr", "locationdesc")
    .agg(
        f.sum("numerator").alias("total_affected_patients"),
        f.sum("sample_size").alias("total_sample_size"),
        f.round(f.avg("data_value"), 2).alias("crude_prevalence_pct"),
        f.round(f.avg("low_confidence_limit"), 2).alias("low_ci"),
        f.round(f.avg("high_confidence_limit"), 2).alias("high_ci"),
    )
    .withColumn("state_rank", f.dense_rank().over(state_rank_window))
    .filter(f.col("state_rank") <= TOP_N_STATES)
    .orderBy("state_rank")
)

top_states_df.write.mode("overwrite").saveAsTable(GOLD_STATES_TABLE)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 8: Final Demographic & Feasibility Summary Table (Across Top Priority States)

# COMMAND ----------

demographic_summary_df = (
    granular_df
    .join(top_states_df.select("locationabbr", "state_rank"), on="locationabbr", how="inner")
    .filter(f.col("riskfactorid") == ROLLUP_RF_ID)
    .groupBy("state_rank", "locationabbr", "locationdesc", "age", "sex", "raceethnicity")
    .agg(
        f.sum("numerator").alias("affected_patients"),
        f.sum("sample_size").alias("sample_size"),
        f.round(f.avg("data_value"), 2).alias("prevalence_pct"),
        f.round(f.avg("low_confidence_limit"), 2).alias("low_ci"),
        f.round(f.avg("high_confidence_limit"), 2).alias("high_ci"),
    )
    .orderBy("state_rank", "age", "sex", "raceethnicity")
)

demographic_summary_df.write.mode("overwrite").saveAsTable(GOLD_DEMO_TABLE)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Attrition Funnel

# COMMAND ----------

funnel_window = Window.orderBy("step_num")

final_funnel_df = (
    step_1_n
    .unionByName(step_2_n)
    .unionByName(step_3_n)
    .unionByName(step_4_n)
    .unionByName(step_5_n)
    .withColumn("prev_row_count", f.lag("row_count").over(funnel_window))
    .withColumn("attrition_count", f.coalesce(f.col("prev_row_count") - f.col("row_count"), f.lit(0)))
    .drop("prev_row_count")
    .orderBy("step_num")
)

final_funnel_df.write.mode("overwrite").saveAsTable(GOLD_FUNNEL_TABLE)

display(final_funnel_df)
display(risk_factor_summary)
display(top_states_df)
display(demographic_summary_df)
