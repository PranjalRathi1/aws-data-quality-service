"""The pipeline steps for one month. Airflow tasks and the API call these functions.

Run all steps for one month:   python -m src.pipeline 2024 6
Run all 8 months in order:     python -m src.pipeline all
"""

import sys

from src import db
from src.athena_checks import run_athena_checks
from src.detect import run_detection
from src.ingest import run_ingestion
from src.profile import run_profile

# The 8 months of the project, in the order a monthly pipeline would see them
MONTHS = [(2024, 6), (2024, 7), (2024, 8), (2024, 9), (2024, 10), (2024, 11), (2024, 12), (2025, 1)]


# Step 1: ingest the month into S3 and record a new run. Returns the run_id.
def step_ingest(year, month):
    db.create_tables()
    summary = run_ingestion(year, month)
    db.save_ingest_run(summary)
    return summary["run_id"]


# Step 2: profile the curated data of this run and store the results
def step_profile(run_id):
    run = db.get_run(run_id)
    profile = run_profile(run["year"], run["month"])
    # Safety check: the curated file must still belong to this run (not overwritten by a newer run)
    if profile["run_id"] != run_id:
        raise RuntimeError(f"Curated data belongs to run {profile['run_id']}, not {run_id}")
    db.save_profile(run_id, profile)
    print(f"Profiled {run_id}: {profile['row_count']} rows")


# Step 3: compare with earlier runs and store alerts
def step_detect(run_id):
    alerts = run_detection(run_id)
    print(f"Detection for {run_id}: {len(alerts)} alert(s)")
    for alert in alerts:
        print(f"  [{alert['severity'].upper()}] {alert['alert_type']}: {alert['message']}")
    return alerts


# Step 4: make sure Glue knows the table, then check the month with Athena
def step_athena_checks(run_id):
    db.create_tables()
    run_athena_checks(run_id)


# Run all steps for one month
def run_month(year, month):
    run_id = step_ingest(year, month)
    step_profile(run_id)
    step_detect(run_id)
    step_athena_checks(run_id)
    return run_id


if __name__ == "__main__":
    try:
        if len(sys.argv) == 2 and sys.argv[1] == "all":
            for y, m in MONTHS:
                run_month(y, m)
        elif len(sys.argv) == 3:
            run_month(int(sys.argv[1]), int(sys.argv[2]))
        else:
            print("Usage: python -m src.pipeline <year> <month>   or   python -m src.pipeline all")
            sys.exit(1)
    except Exception as error:
        print(f"Pipeline failed: {error}")
        sys.exit(1)
