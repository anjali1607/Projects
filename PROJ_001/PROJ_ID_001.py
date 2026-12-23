# Databricks notebook source
# MAGIC %md
# MAGIC Project Header -
# MAGIC
# MAGIC Jira Link
# MAGIC
# MAGIC Date: 12/23/2026
# MAGIC
# MAGIC Author: Anjali Sharma
# MAGIC
# MAGIC Code reviewer:  TBD
# MAGIC
# MAGIC Output: 
# MAGIC
# MAGIC Description:
# MAGIC
# MAGIC Output Format:
# MAGIC

# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

# MAGIC %%capture
# MAGIC %pip install gspread PyYAML

# COMMAND ----------

import os
import pathlib
import sys
import yaml
from typing import Final


# COMMAND ----------

import pyspark.sql.functions as f
from databricks.sdk.runtime import dbutils
from databricks.sdk.service import workspace
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from pyspark.sql.window import Window
# from pyspark.sql.functions import col, lit, row_number, count, sum, avg, max, min, countDistinct, count, sum, avg, max, min, countDistinct, count, sum, avg, max, min, countDistinct, count, sum, avg, max, min, countDistinct

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions","auto")

# COMMAND ----------

USERNAME : Final = spark.sql("select current_user() as user").collect()[0]['user'] #.split('@')[0]
print(USERNAME)

# COMMAND ----------

# PROJECT_DIRECTORY: Final = str(
#     pathlib.Path(
#         dbutils.notebook.entry_point.getDButils()
#         .notebook()
#         .getContext()
#         .notebookPath()
#         .get()
#     ).parent
# )
# print(PROJECT_DIRECTORY)

# USER_DIRECTORY: Final = str(
#     pathlib.Path(
#         PROJECT_DIRECTORY
#     ).parent[-3]
# )/

# print(PROJECT_DIRECTORY)
# print(USER_DIRECTORY)

#/Users/anjali1607sharma@gmail.com/qs_iris_repo/Feasibilities/feasibility_001/FEAS-001
#/Users/anjali1607sharma@gmail.com

# COMMAND ----------

PROJECT_DIRECTORY: Final = os.getcwd()
print(PROJECT_DIRECTORY)

# COMMAND ----------

# Used to import other packages from other clonned repos like qs_general
# sys.path.append(f"/Workspace/Users/{USER_DIRECTOY}/qs_general")
# from common_utils import (
#     write_to_gsheet,
#     read_from_gsheet
# )

