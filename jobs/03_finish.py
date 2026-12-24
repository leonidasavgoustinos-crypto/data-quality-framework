# Databricks notebook source
# MAGIC %md
# MAGIC # 3. Finish
# MAGIC Runs once after the For each task (run if: **All done**) and closes the shared `result_id`.
# MAGIC
# MAGIC Task parameters:
# MAGIC - `result_id` = `{{tasks.prepare.values.result_id}}`
# MAGIC - `table_count` = `{{tasks.prepare.values.table_count}}`

# COMMAND ----------

from pathlib import Path
import sys

sys.path.insert(0, str(Path.cwd().parent))

from job_params import read_job_params
from framework.parallel_dq import finish_run

p = read_job_params(dbutils)

dbutils.widgets.text("result_id", "")
dbutils.widgets.text("table_count", "")
result_id = dbutils.widgets.get("result_id").strip()
table_count = dbutils.widgets.get("table_count").strip()

if not result_id or not table_count:
    raise ValueError("result_id and table_count are required")

# COMMAND ----------

status = finish_run(
    result_id=result_id,
    expected_tables=int(table_count),
    project_name=p["project_name"],
    display_logs=p["display_logs"],
)

print(f"result_id {result_id}: {status}")
