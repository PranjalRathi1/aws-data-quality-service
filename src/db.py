"""Read and write the run history in PostgreSQL using SQLAlchemy + plain SQL."""

from sqlalchemy import create_engine, text

from src import config

_engine = None


# Create the database connection once and reuse it (a "connection pool")
def get_engine():
    global _engine
    if _engine is None:
        url = (f"postgresql+psycopg2://{config.POSTGRES_USER}:{config.POSTGRES_PASSWORD}"
               f"@{config.POSTGRES_HOST}:{config.POSTGRES_PORT}/{config.POSTGRES_DB}")
        _engine = create_engine(url)
    return _engine


# Run sql/create_tables.sql. Safe to call every time because it uses IF NOT EXISTS.
def create_tables():
    sql = (config.PROJECT_ROOT / "sql" / "create_tables.sql").read_text()
    with get_engine().begin() as conn:
        conn.execute(text(sql))


# Save a new run right after ingestion (status = 'ingested')
def save_ingest_run(summary):
    sql = """
        INSERT INTO runs (run_id, year, month, source_file, raw_rows, dropped_rows, status)
        VALUES (:run_id, :year, :month, :source_file, :raw_rows, :dropped_rows, 'ingested')
    """
    with get_engine().begin() as conn:
        conn.execute(text(sql), summary)


# Change the status of a run, e.g. 'profiled' -> 'checked'
def update_run_status(run_id, status):
    with get_engine().begin() as conn:
        conn.execute(text("UPDATE runs SET status = :status WHERE run_id = :run_id"),
                     {"status": status, "run_id": run_id})


# Fetch one run as a dict, or None if it does not exist
def get_run(run_id):
    # Question: what do we know about this run?
    sql = "SELECT * FROM runs WHERE run_id = :run_id"
    with get_engine().connect() as conn:
        row = conn.execute(text(sql), {"run_id": run_id}).mappings().first()
    return dict(row) if row else None


# Save the profile of a run: totals on the run row, plus one row per column and per rule.
# We delete old rows for this run first, so profiling twice does not duplicate anything.
def save_profile(run_id, profile):
    columns = [{"run_id": run_id, "min_value": None, "max_value": None, "mean_value": None,
                "median_value": None, **col} for col in profile["columns"]]
    rules = [{"run_id": run_id, **rule} for rule in profile["rules"]]
    with get_engine().begin() as conn:
        conn.execute(text("""
            UPDATE runs SET row_count = :row_count, column_count = :column_count,
                   duplicate_rows = :duplicate_rows, status = 'profiled'
            WHERE run_id = :run_id"""), {**profile, "run_id": run_id})
        conn.execute(text("DELETE FROM column_profiles WHERE run_id = :run_id"), {"run_id": run_id})
        conn.execute(text("DELETE FROM rule_results WHERE run_id = :run_id"), {"run_id": run_id})
        conn.execute(text("""
            INSERT INTO column_profiles (run_id, column_name, data_type, null_count, null_rate,
                                         min_value, max_value, mean_value, median_value)
            VALUES (:run_id, :column_name, :data_type, :null_count, :null_rate,
                    :min_value, :max_value, :mean_value, :median_value)"""), columns)
        conn.execute(text("""
            INSERT INTO rule_results (run_id, rule_name, failed_rows, failed_rate)
            VALUES (:run_id, :rule_name, :failed_rows, :failed_rate)"""), rules)


# Column profiles of one run (used for drift / null-spike checks and by the API)
def get_column_profiles(run_id):
    # Question: which columns did this run have, with which type, null rate and stats?
    sql = """
        SELECT column_name, data_type, null_count, null_rate,
               min_value, max_value, mean_value, median_value
        FROM column_profiles
        WHERE run_id = :run_id
        ORDER BY id
    """
    with get_engine().connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), {"run_id": run_id}).mappings()]


# The latest profiled run of every month BEFORE the given month, oldest first.
# If a month was run twice we keep only its latest run (the later row overwrites the dict key).
def get_previous_runs(year, month):
    # Question: which profiled runs exist for earlier months?
    sql = """
        SELECT run_id, year, month, row_count, started_at
        FROM runs
        WHERE row_count IS NOT NULL
          AND (year * 100 + month) < :period
        ORDER BY year, month, started_at
    """
    with get_engine().connect() as conn:
        rows = conn.execute(text(sql), {"period": year * 100 + month}).mappings().all()
    latest_per_month = {}
    for row in rows:
        latest_per_month[(row["year"], row["month"])] = dict(row)
    return list(latest_per_month.values())


# Replace the alerts of the given types for a run (so re-running a check does not duplicate).
# Only those types are deleted, so detection and Athena checks do not erase each other's alerts.
def save_alerts(run_id, alerts, alert_types):
    with get_engine().begin() as conn:
        conn.execute(text("DELETE FROM alerts WHERE run_id = :run_id AND alert_type = ANY(:types)"),
                     {"run_id": run_id, "types": alert_types})
        if alerts:
            conn.execute(text("""
                INSERT INTO alerts (run_id, alert_type, severity, column_name, message)
                VALUES (:run_id, :alert_type, :severity, :column_name, :message)"""),
                [{"run_id": run_id, **alert} for alert in alerts])


# Save one Athena query and how many bytes it scanned (this is what Athena charges for)
def save_athena_query(run_id, query_name, result):
    sql = """
        INSERT INTO athena_queries (run_id, query_name, query_execution_id, bytes_scanned, execution_ms)
        VALUES (:run_id, :query_name, :query_id, :bytes_scanned, :execution_ms)
    """
    with get_engine().begin() as conn:
        conn.execute(text(sql), {"run_id": run_id, "query_name": query_name, **result})


# ---------------------------------------------------------------------------
# Read-only queries used by the API
# ---------------------------------------------------------------------------

# Most recent runs first
def list_runs(limit):
    # Question: which runs happened most recently, and what did they find?
    sql = """
        SELECT run_id, year, month, source_file, raw_rows, dropped_rows, row_count,
               column_count, duplicate_rows, status, started_at
        FROM runs
        ORDER BY started_at DESC
        LIMIT :limit
    """
    with get_engine().connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), {"limit": limit}).mappings()]


# Rule results of one run
def get_rule_results(run_id):
    # Question: how many rows failed each rule in this run?
    sql = """
        SELECT rule_name, failed_rows, failed_rate
        FROM rule_results
        WHERE run_id = :run_id
        ORDER BY rule_name
    """
    with get_engine().connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), {"run_id": run_id}).mappings()]


# All alerts, newest first, optionally only one severity
def list_alerts(severity=None):
    # Question: which problems were found, in which month, and how serious are they?
    sql = """
        SELECT a.id, a.run_id, r.year, r.month, a.alert_type, a.severity,
               a.column_name, a.message, a.created_at
        FROM alerts AS a
        JOIN runs AS r ON r.run_id = a.run_id
    """
    params = {}
    if severity is not None:
        sql += " WHERE a.severity = :severity"
        params["severity"] = severity
    sql += " ORDER BY a.created_at DESC, a.id"
    with get_engine().connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), params).mappings()]


# Alerts of one type for one run (e.g. the schema_drift alerts of a run)
def get_alerts_for_run(run_id, alert_type):
    # Question: which alerts of this type did this run raise?
    sql = """
        SELECT severity, column_name, message
        FROM alerts
        WHERE run_id = :run_id AND alert_type = :alert_type
        ORDER BY id
    """
    with get_engine().connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), {"run_id": run_id, "alert_type": alert_type}).mappings()]


# The latest run of every month (= every month before the year 9999)
def get_latest_runs():
    return get_previous_runs(9999, 12)
