import json


def read_job_params(dbutils):
    """Create the widgets shared by all DQ job notebooks and return their values.

    Job parameters with the same names override these defaults automatically.
    """
    dbutils.widgets.text("apply_at", "gold")
    dbutils.widgets.dropdown("run_mode", "all", ["all", "error", "warning"])
    dbutils.widgets.text("project_name", "")
    dbutils.widgets.text("filter_values", "")  # JSON, e.g. {"date": ["2025-01-01"]}
    dbutils.widgets.dropdown("full_scan", "false", ["true", "false"])
    dbutils.widgets.dropdown("display_logs", "true", ["true", "false"])

    apply_at = dbutils.widgets.get("apply_at").strip()
    if not apply_at:
        raise ValueError("apply_at is required")

    filter_values = dbutils.widgets.get("filter_values").strip()

    return {
        "apply_at": apply_at,
        "run_mode": dbutils.widgets.get("run_mode").strip(),
        "project_name": dbutils.widgets.get("project_name").strip() or None,
        "filter_values": json.loads(filter_values) if filter_values else None,
        "full_scan": dbutils.widgets.get("full_scan") == "true",
        "display_logs": dbutils.widgets.get("display_logs") == "true",
    }
