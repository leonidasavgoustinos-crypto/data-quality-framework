# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Prepare
# MAGIC Opens one `result_id` for the whole job run and finds the tables to check.
# MAGIC Publishes `result_id`, `tables` and `table_count` as task values for the next tasks.

# COMMAND ----------

from pathlib import Path
import sys

# The notebook runs from its own folder (jobs/), so the repo root is one level up.
sys.path.insert(0, str(Path.cwd().parent))

from job_params import read_job_params
from framework.parallel_dq import start_run

p = read_job_params(dbutils)

# COMMAND ----------

result_id, tables = start_run(
    apply_at=p["apply_at"],
    run_mode=p["run_mode"],
    filter_values=p["filter_values"],
    project_name=p["project_name"],
    display_logs=p["display_logs"],
    full_scan=p["full_scan"],
)

print(f"result_id = {result_id}")
print(f"{len(tables)} table(s) to check:")
for t in tables:
    print(f"  - {t}")

# COMMAND ----------

dbutils.jobs.taskValues.set(key="result_id", value=result_id)
dbutils.jobs.taskValues.set(key="tables", value=tables)
dbutils.jobs.taskValues.set(key="table_count", value=len(tables))
