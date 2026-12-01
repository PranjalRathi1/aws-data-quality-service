"""Phase 5: query the curated data with Athena and record how many bytes each query scanned.

Per run : one check query on that month's partition; the trip count must match our profile.
Report  : a few queries over all months (python -m src.athena_checks report).
"""

import sys
import time

from src import config, db
from src.detect import make_alert
from src.glue_catalog import PARTITION_COLUMNS, TABLE_NAME, ensure_catalog_up_to_date

# Queries over all months, run once for the report. Each comment = the question it answers.
REPORT_QUERIES = {
    # How many trips were there per month?
    "trips_per_month": f"""
        SELECT year, month, COUNT(*) AS trips
        FROM {TABLE_NAME}
        GROUP BY year, month
        ORDER BY year, month""",
    # What was the average fare per month?
    "avg_fare_per_month": f"""
        SELECT year, month, ROUND(AVG(fare_amount), 2) AS avg_fare
        FROM {TABLE_NAME}
        GROUP BY year, month
        ORDER BY year, month""",
    # In which months is the new cbd_congestion_fee column filled in? (shows the schema drift)
    "cbd_fee_rows_per_month": f"""
        SELECT year, month, COUNT(cbd_congestion_fee) AS rows_with_fee
        FROM {TABLE_NAME}
        GROUP BY year, month
        ORDER BY year, month""",
}


# Athena client from our AWS CLI profile
def get_athena_client():
    return config.get_boto3_session().client("athena")


# Poll Athena every second until the query is finished. Raise an error if it failed.
def wait_for_query(athena, query_id, max_wait_seconds=120):
    for _ in range(max_wait_seconds):
        execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = execution["Status"]["State"]
        if state == "SUCCEEDED":
            return execution
        if state in ("FAILED", "CANCELLED"):
            reason = execution["Status"].get("StateChangeReason", "unknown reason")
            raise RuntimeError(f"Athena query {state}: {reason}")
        time.sleep(1)
    raise RuntimeError(f"Athena query {query_id} did not finish in {max_wait_seconds} seconds")


# Turn Athena's result format into a list of column names and a list of rows
def fetch_rows(athena, query_id):
    result_rows = athena.get_query_results(QueryExecutionId=query_id)["ResultSet"]["Rows"]
    if not result_rows:
        return [], []
    header = [cell.get("VarCharValue") for cell in result_rows[0]["Data"]]
    rows = [[cell.get("VarCharValue") for cell in row["Data"]] for row in result_rows[1:]]
    return header, rows


# Run one SQL query in our workgroup (which has the 100 MB scan limit) and return the results
def run_query(athena, sql):
    started = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": config.GLUE_DATABASE},
        WorkGroup=config.ATHENA_WORKGROUP,
    )
    query_id = started["QueryExecutionId"]
    execution = wait_for_query(athena, query_id)
    stats = execution["Statistics"]
    header, rows = fetch_rows(athena, query_id)
    return {
        "query_id": query_id,
        "bytes_scanned": stats.get("DataScannedInBytes", 0),
        "execution_ms": stats.get("EngineExecutionTimeInMillis"),
        "columns": header,
        "rows": rows,
    }


# Register a month's folder as a partition. DDL queries like this are free in Athena,
# so we do this every month instead of paying for a crawler run.
def add_partition(athena, year, month):
    location = f"s3://{config.S3_BUCKET}/curated/{config.DATASET}/year={year}/month={month:02d}/"
    sql = (f"ALTER TABLE {TABLE_NAME} ADD IF NOT EXISTS "
           f"PARTITION (year = '{year}', month = '{month:02d}') LOCATION '{location}'")
    run_query(athena, sql)
    print(f"Partition year={year}/month={month:02d} is registered")


# SQL for the per-run check. The WHERE on partition columns makes Athena read only this month.
# year and month are integers from our own code, so building the SQL string is safe here.
def build_month_check_query(year, month):
    # Question: how many trips and what average fare does Athena see for this month?
    return (f"SELECT COUNT(*) AS trips, ROUND(AVG(fare_amount), 2) AS avg_fare "
            f"FROM {TABLE_NAME} WHERE year = '{year}' AND month = '{month:02d}'")


# Athena check for one run: sync catalog, register partition, query, compare with the profile
def run_athena_checks(run_id):
    run = db.get_run(run_id)
    expected = [c["column_name"] for c in db.get_column_profiles(run_id)]
    ensure_catalog_up_to_date(expected + config.METADATA_COLUMNS + PARTITION_COLUMNS)

    athena = get_athena_client()
    add_partition(athena, run["year"], run["month"])
    result = run_query(athena, build_month_check_query(run["year"], run["month"]))
    db.save_athena_query(run_id, "month_check", result)

    athena_trips = int(result["rows"][0][0])
    print(f"Athena: {athena_trips} trips, avg fare {result['rows'][0][1]}, "
          f"scanned {result['bytes_scanned']} bytes")
    alerts = []
    if athena_trips != run["row_count"]:
        message = f"Athena sees {athena_trips} rows but the profile counted {run['row_count']}"
        alerts.append(make_alert("athena_mismatch", "critical", message))
    db.save_alerts(run_id, alerts, ["athena_mismatch"])
    db.update_run_status(run_id, "complete")
    return result


# Run the report queries over all months, print them and save the bytes scanned
def run_report():
    athena = get_athena_client()
    for name, sql in REPORT_QUERIES.items():
        result = run_query(athena, sql)
        db.save_athena_query(None, name, result)
        print(f"\n{name} (scanned {result['bytes_scanned']} bytes)")
        print("  " + " | ".join(result["columns"]))
        for row in result["rows"]:
            print("  " + " | ".join(str(v) for v in row))


if __name__ == "__main__":
    try:
        if len(sys.argv) == 2 and sys.argv[1] == "report":
            run_report()
        elif len(sys.argv) == 2:
            run_athena_checks(sys.argv[1])
        else:
            print("Usage: python -m src.athena_checks <run_id>   or   python -m src.athena_checks report")
            sys.exit(1)
    except Exception as error:
        print(f"Athena checks failed: {error}")
        sys.exit(1)
