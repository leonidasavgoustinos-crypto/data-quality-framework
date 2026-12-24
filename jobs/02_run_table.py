# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Run table
# MAGIC Runs inside the For each task: checks ONE table under the shared `result_id`.
# MAGIC
# MAGIC Task parameters:
# MAGIC - `table_name` = `{{input}}`
# MAGIC - `result_id` = `{{tasks.prepare.values.result_id}}`

# COMMAND ----------

from pathlib import Path
import sys

sys.path.insert(0, str(Path.cwd().parent))

from job_params import read_job_params
from framework.parallel_dq import run_table

p = read_job_params(dbutils)

dbutils.widgets.text("table_name", "")
dbutils.widgets.text("result_id", "")
table_name = dbutils.widgets.get("table_name").strip()
result_id = dbutils.widgets.get("result_id").strip()

if not table_name or not result_id:
    raise ValueError("table_name and result_id are required")

# COMMAND ----------

status = run_table(
    result_id=result_id,
    full_table_name=table_name,
    apply_at=p["apply_at"],
    run_mode=p["run_mode"],
    filter_values=p["filter_values"],
    project_name=p["project_name"],
    display_logs=p["display_logs"],
    full_scan=p["full_scan"],
)

print(f"{table_name}: {status}")
