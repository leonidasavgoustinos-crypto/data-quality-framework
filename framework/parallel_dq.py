
from pyspark.sql import functions as F
from .constants import *
from .run_time_params import RunTimeParams
from .utils import *
from .logging import *
from .dq_framework import _run_dq_for_single_table


def _build_params(apply_at, run_mode, filter_values, project_name, full_table_name, display_logs, full_scan, result_id=None):
    params = RunTimeParams()
    load_params_user_input(params, apply_at, filter_values, project_name, full_table_name, run_mode, display_logs, full_scan)
    params.result.result_id = result_id
    return params


def start_run(apply_at, run_mode, filter_values=None, project_name=None, display_logs=None, full_scan=False):

    params = _build_params(apply_at, run_mode, filter_values, project_name, None, display_logs, full_scan)

    try:
        log_start(params)
        log_user_input(params)

        get_project_id(params)
        open_result(params)

        df_active_rules = get_active_rules(params)
        log_active_rules(df_active_rules, params)

        rows = df_active_rules.select("catalog", "schema", "table").distinct().collect()
        tables = sorted(f"{r['catalog']}.{r['schema']}.{r['table']}" for r in rows)

        return params.result.result_id, tables

    except Exception as e:
        print("Code failure")
        handle_execution_failure(params, e)
        raise


def run_table(result_id, full_table_name, apply_at, run_mode, filter_values=None, project_name=None, display_logs=None, full_scan=False):

    params = _build_params(apply_at, run_mode, filter_values, project_name, full_table_name, display_logs, full_scan, result_id)

    try:
        get_project_id(params)

        rules_by_table = group_rules_by_table(get_active_rules(params).collect())
        if not rules_by_table:
            raise ValueError(f"No active rules found for {full_table_name} (apply_at={apply_at}, run_mode={run_mode})")

        for table_rows in rules_by_table.values():
            _run_dq_for_single_table(table_rows, params, None)

        return params.result.table_status

    except Exception as e:
        print("Code failure")
        _handle_table_failure(params, e)
        raise


def _handle_table_failure(params, exc):
    # Like handle_execution_failure, but only marks this table as code_error
    params.result.error_message = str(exc).replace("\n", " ")

    if params.result.table_in_progress:
        params.result.table_status = CODE_ERROR
        params.result.table_end_timestamp = params.result.table_end_timestamp or utc_now()
        for write_step in (write_result_rules, write_result_table):
            try:
                write_step(params)
            except Exception as audit_exc:
                print(f"Could not write failure audit ({write_step.__name__}): {audit_exc}")
        cleanup_table(params)
        params.result.table_in_progress = False


def finish_run(result_id, expected_tables, project_name=None, display_logs=None):

    params = _build_params(None, None, None, project_name, None, display_logs, False, result_id)

    try:
        get_project_id(params)
        close_result(params)

        code_errors = spark.table(RESULT_TABLE).filter(
            (F.col("result_id") == result_id) & (F.col("status") == CODE_ERROR)
        ).count()
        missing = expected_tables - params.result.tables_evaluated

        if code_errors > 0 or missing > 0:
            print(f"{code_errors} table(s) failed with a code error, {missing} table(s) wrote no result")
            update_result_execution_failure(params)
            status = CODE_ERROR
        else:
            status = spark.table(RESULT).filter(F.col("result_id") == result_id).select("status").first()["status"]

        log_execution_summary(params)
        log_end(params)

        return status

    except Exception as e:
        print("Code failure")
        handle_execution_failure(params, e)
        raise
